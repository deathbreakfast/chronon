//! Child policy - how a child job's runs relate to the parent run that spawned them.

use serde::{Deserialize, Serialize};

/// How a child job's set relates to the parent run that spawned it.
///
/// Set on the **child** job with `JobBuilder::children` and stored in
/// [`Job::parent_limits_json`](crate::Job::parent_limits_json). Read it back with
/// [`Job::child_policy`](crate::Job::child_policy).
///
/// # Examples
///
/// ```
/// use chronon_core::{ChildPolicy, OnChildFailure, ParentWaits};
///
/// let policy = ChildPolicy::default();
/// assert_eq!(policy.parent_waits, ParentWaits::ForAll);
/// assert_eq!(policy.on_child_failure, OnChildFailure::Continue);
/// assert!(policy.then.is_none());
/// ```
///
/// Fail the parent when any child fails, and start a follow-up job once the set settles:
///
/// ```
/// use chronon_core::{ChildPolicy, Job, OnChildFailure, ParentWaits};
///
/// let mut child = Job::new("reindex-part", "reindex_part");
/// child.set_child_policy(&ChildPolicy {
///     on_child_failure: OnChildFailure::FailParent,
///     then: Some("notify-job-id".into()),
///     ..ChildPolicy::default()
/// });
///
/// let policy = child.child_policy();
/// assert_eq!(policy.on_child_failure, OnChildFailure::FailParent);
/// assert_eq!(policy.parent_waits, ParentWaits::ForAll);
/// assert_eq!(policy.then.as_deref(), Some("notify-job-id"));
/// ```
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ChildPolicy {
    /// Whether the parent run stays open until its sets settle.
    #[serde(default)]
    pub parent_waits: ParentWaits,
    /// What a child that failed after its last attempt does to its set and parent.
    #[serde(default)]
    pub on_child_failure: OnChildFailure,
    /// What a retried parent's spawn does with children that already succeeded.
    #[serde(default)]
    pub on_parent_retry: OnParentRetry,
    /// [`Job::job_id`](crate::Job::job_id) of a child or manual job to start once when a set
    /// settles. Its run sees `parent.*` values pointing at the parent run.
    ///
    /// The run uses the `then` job's own stored actor (the parent's when it has none), the
    /// same identity a Run now of that job would get. That actor is not checked with
    /// [`ContextFactory::may_act_as`](crate::ContextFactory::may_act_as), so whoever may
    /// configure this policy decides it, and the parent's outputs are bound into its params.
    /// A System actor is never used when the parent itself isn't System: that `then` is
    /// skipped.
    #[serde(default)]
    pub then: Option<String>,
    /// Who each child runs as.
    #[serde(default)]
    pub actor: ChildActor,
}

/// Whether the parent run waits for its children. See [`ChildPolicy::parent_waits`].
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ParentWaits {
    /// The parent stays `Running` after its script returns, until every set it spawned has
    /// settled; it then ends per [`OnChildFailure`].
    #[default]
    ForAll,
    /// The parent ends when its script returns. Its sets still settle and start `then`.
    Never,
}

/// What a child that failed after its last attempt does. See [`ChildPolicy::on_child_failure`].
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OnChildFailure {
    /// Carry on with the rest of the set; the parent still succeeds.
    #[default]
    Continue,
    /// Cancel the set's children that are still queued and fail the parent right away.
    StopSiblings,
    /// Let the rest of the set finish, then fail the parent.
    FailParent,
}

/// What a retried parent's spawn does. See [`ChildPolicy::on_parent_retry`].
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OnParentRetry {
    /// Children whose `child.key` (or index, for count sets) already succeeded under the same
    /// root run are recorded as skipped and count toward success.
    #[default]
    SkipFinished,
    /// Spawn every child again.
    RerunAll,
}

/// Who each child runs as. See [`ChildPolicy::actor`].
///
/// None of these produce a System actor unless the parent itself runs as System.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ChildActor {
    /// Copy the parent run's actor.
    #[default]
    Inherit,
    /// Read the actor from this field of each child's item. The host's
    /// [`ContextFactory::may_act_as`](crate::ContextFactory::may_act_as) must allow the parent's
    /// actor to act as it.
    FromItem(String),
    /// Run every child as this service user (`{"ServiceUser": id}`), when
    /// [`ContextFactory::may_act_as`](crate::ContextFactory::may_act_as) allows it.
    ServiceUser(String),
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn empty_object_loads_defaults() {
        let policy: ChildPolicy = serde_json::from_value(json!({})).unwrap();
        assert_eq!(policy, ChildPolicy::default());
        assert_eq!(policy.on_parent_retry, OnParentRetry::SkipFinished);
        assert_eq!(policy.actor, ChildActor::Inherit);
    }

    #[test]
    fn policy_round_trips() {
        let policy = ChildPolicy {
            parent_waits: ParentWaits::Never,
            on_child_failure: OnChildFailure::StopSiblings,
            on_parent_retry: OnParentRetry::RerunAll,
            then: Some("report".into()),
            actor: ChildActor::FromItem("actor".into()),
        };
        let value = serde_json::to_value(&policy).unwrap();
        assert_eq!(value["actor"], json!({"from_item": "actor"}));
        assert_eq!(value["on_child_failure"], "stop_siblings");
        let back: ChildPolicy = serde_json::from_value(value).unwrap();
        assert_eq!(back, policy);
    }
}
