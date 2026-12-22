//! Error types for Chronon.

use std::error::Error;

use thiserror::Error;

/// Result type alias for Chronon operations.
pub type Result<T> = std::result::Result<T, ChrononError>;

/// Errors that can occur in Chronon operations.
///
/// Returned by [`SchedulerStore`](crate::store::SchedulerStore) implementations, the runtime
/// builder, and script dispatch. Hosts typically map these to HTTP status codes or log events.
#[derive(Debug, Error)]
pub enum ChrononError {
    /// No script with the requested name is registered or persisted.
    #[error("script not found: {0}")]
    ScriptNotFound(String),

    /// No job with the requested id or name exists in storage.
    #[error("job not found: {0}")]
    JobNotFound(String),

    /// No run with the requested id exists in storage.
    #[error("run not found: {0}")]
    RunNotFound(String),

    /// Cron expression failed validation (syntax or unsupported field).
    #[error("invalid cron expression: {0}")]
    InvalidCron(String),

    /// IANA timezone string could not be parsed.
    #[error("invalid timezone: {0}")]
    InvalidTimezone(String),

    /// Job parameters, actor JSON, or handler inputs failed validation or deserialization.
    #[error("parameter error: {0}")]
    ParamError(String),

    /// Job references a script name that does not match the registered script identity.
    #[error("script mismatch for job '{job_name}': expected '{expected}', got '{actual}'")]
    ScriptMismatch {
        /// Script name recorded on the job revision.
        expected: String,
        /// Script name resolved from the live registry or request.
        actual: String,
        /// Human-readable job name for error messages.
        job_name: String,
    },

    /// Another job already uses this [`Job::job_name`](crate::models::Job::job_name) under a
    /// different `job_id`. Reuse `existing_job_id` to update that job, or delete it first.
    #[error("job name '{job_name}' is already used by job '{existing_job_id}'")]
    JobNameTaken {
        /// The job name that collided.
        job_name: String,
        /// `job_id` of the job that already holds the name.
        existing_job_id: String,
    },

    /// Run now was refused: every slot of the job is taken and its
    /// [`Job::on_busy`](crate::models::Job::on_busy) is [`OnBusy::Skip`](crate::models::OnBusy::Skip).
    #[error("job '{job_id}' is busy: {active} of {limit} runs are going")]
    Busy {
        /// The job that is full.
        job_id: String,
        /// Claimed and running runs of the job when the request was refused.
        active: i64,
        /// The job's [`Job::concurrency`](crate::models::Job::concurrency).
        limit: i32,
    },

    /// A sharded job's cursor field can't be walked: no
    /// [`CursorSource`](crate::CursorSource) is registered for it, it isn't indexed, or its
    /// bounds aren't values Chronon can cut into ranges.
    #[error("cursor '{field}' of job '{job_id}': {reason}")]
    Cursor {
        /// Job whose sharding names the field.
        job_id: String,
        /// Cursor field, such as `Photo.id`.
        field: String,
        /// Why the field can't be used.
        reason: String,
    },

    /// Underlying storage backend failed or returned an unexpected condition.
    #[error("storage error: {message}")]
    StorageError {
        /// Human-readable summary (stable for logs and HTTP bodies).
        message: String,
        /// Optional underlying backend error for `Error::source` chains.
        #[source]
        source: Option<Box<dyn Error + Send + Sync>>,
    },

    /// A job's params template is malformed, names an unknown run value, names one the job's
    /// shape can't have, or names a value missing when the run is created.
    ///
    /// The message names the param and the run value, never a resolved value.
    #[error("template error in job '{job_id}', param '{param}', run value '{name}': {reason}")]
    Template {
        /// Job whose params hold the template (empty when the job is not known yet).
        job_id: String,
        /// Path of the param in the params JSON (`tag`, `filter.from`, `ids.0`).
        param: String,
        /// Run value name (`child.index`), or the offending text for [`TemplateErrorReason::Malformed`].
        name: String,
        /// What went wrong.
        reason: TemplateErrorReason,
    },

    /// A run tried to publish more outputs than allowed through `set_output`.
    #[error("outputs of run '{run_id}' exceed the limit of {limit}")]
    OutputTooLarge {
        /// Run publishing the outputs.
        run_id: String,
        /// The limit it hit (`64 keys` or `16384 bytes`).
        limit: String,
    },

    /// Run control (`set_output`, `children`) was called on a context with no coordinator behind it.
    #[error("run control is not available outside a Chronon worker run")]
    RunControlUnavailable,

    /// A parent run's spawn was refused; nothing was written.
    #[error("spawn of '{child_job}' by run '{parent_run_id}' refused: {reason}")]
    SpawnRefused {
        /// The run that tried to spawn.
        parent_run_id: String,
        /// Child job name it asked for.
        child_job: String,
        /// Why.
        reason: crate::spawn::SpawnRefusal,
    },

    /// A spawn named a child actor the parent's actor may not act as; nothing was written.
    #[error("run '{parent_run_id}' may not start '{child_job}' runs as that actor")]
    ActorNotAllowed {
        /// The run that tried to spawn.
        parent_run_id: String,
        /// Child job name it asked for.
        child_job: String,
    },

    /// Identity / actor reconstruction failed when building script context.
    #[error("identity error: {0}")]
    Identity(String),

    /// Catch-all for invariant violations and bugs.
    #[error("internal error: {0}")]
    Internal(String),

    /// Internal failure that preserves an underlying [`Error::source`] chain (e.g. transport).
    #[error("internal error: {message}")]
    InternalSource {
        /// Human-readable summary.
        message: String,
        /// Underlying cause.
        #[source]
        source: Box<dyn Error + Send + Sync>,
    },
}

/// Why a params template was refused. See [`ChrononError::Template`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TemplateErrorReason {
    /// The name is not in the run-value catalog.
    Unknown,
    /// The name exists but the job's shape can't have it (`child.*` on a cron job).
    NotForShape,
    /// The name has no value for this run.
    Missing,
    /// The placeholder text is not a valid `{name}` (unclosed brace, stray `}`, bad characters).
    Malformed,
    /// The value could not be decoded into the bound parameter's type.
    WrongType,
}

impl std::fmt::Display for TemplateErrorReason {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Unknown => "unknown run value",
            Self::NotForShape => "not available for this job's shape",
            Self::Missing => "no value for this run",
            Self::Malformed => "malformed placeholder",
            Self::WrongType => "value does not fit the parameter's type",
        })
    }
}

impl ChrononError {
    /// Storage failure without an underlying source.
    pub fn storage(message: impl Into<String>) -> Self {
        Self::StorageError {
            message: message.into(),
            source: None,
        }
    }

    /// Storage failure wrapping an underlying error.
    pub fn storage_source(
        message: impl Into<String>,
        source: impl Error + Send + Sync + 'static,
    ) -> Self {
        Self::StorageError {
            message: message.into(),
            source: Some(Box::new(source)),
        }
    }

    /// Internal failure wrapping an underlying error (preserves `Error::source`).
    pub fn internal_source(
        message: impl Into<String>,
        source: impl Error + Send + Sync + 'static,
    ) -> Self {
        Self::InternalSource {
            message: message.into(),
            source: Box::new(source),
        }
    }
}

impl From<serde_json::Error> for ChrononError {
    fn from(err: serde_json::Error) -> Self {
        Self::ParamError(err.to_string())
    }
}
