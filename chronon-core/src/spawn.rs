//! Child spawn requests: what a parent run asks for, and what it gets back.
//!
//! Scripts build [`ChildSpec`]s and hand them to `ctx.children("job").spawn(..)` (from
//! `chronon_runtime::RunControlExt`). The types live here because the [`RunControl`] port does.
//!
//! [`RunControl`]: crate::RunControl
//!
//! # Examples
//!
//! ```
//! use chronon_core::{ChildSpec, IntoChildSpecs};
//! use serde_json::json;
//!
//! assert_eq!(ChildSpec::count(3).into_child_specs().len(), 1);
//!
//! let specs = ["a", "b"]
//!     .into_iter()
//!     .map(|id| ChildSpec::keyed(id).item(json!({ "family_id": id })))
//!     .into_child_specs();
//! assert_eq!(specs.len(), 2);
//! ```

use std::fmt;

use serde::{Deserialize, Serialize};
use serde_json::Value;

/// Most children one spawn can create.
pub const MAX_CHILDREN: u32 = 10_000;

/// One entry of a spawn request.
///
/// Spawn 50 interchangeable children, told apart by `{child.index}`, or one child per item with
/// its own `{child.key}` and `{child.item.*}`. A single spawn can't mix the two.
///
/// # Examples
///
/// ```
/// use chronon_core::{ChildSpec, IntoChildSpecs};
/// use serde_json::json;
///
/// // 50 children: index 0 to 49, count 50.
/// let specs = ChildSpec::count(50).into_child_specs();
/// assert_eq!(specs, vec![ChildSpec::Count(50)]);
///
/// // One child per family, each carrying its item.
/// let specs = ["f1", "f2"]
///     .map(|id| ChildSpec::keyed(id).item(json!({ "family_id": id })))
///     .into_child_specs();
/// assert_eq!(
///     specs[0],
///     ChildSpec::Keyed { key: "f1".into(), item: Some(json!({ "family_id": "f1" })) }
/// );
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ChildSpec {
    /// `n` children with no key or item (`{child.index}` tells them apart).
    Count(u32),
    /// One child with its own key and optional item (`{child.key}`, `{child.item.*}`).
    Keyed {
        /// The child's key, unique within the set.
        key: String,
        /// The child's item.
        item: Option<Value>,
    },
}

impl ChildSpec {
    /// `n` children with no key or item.
    #[must_use]
    pub const fn count(n: u32) -> Self {
        Self::Count(n)
    }

    /// One child with `key` and no item yet.
    #[must_use]
    pub fn keyed(key: impl Into<String>) -> Self {
        Self::Keyed {
            key: key.into(),
            item: None,
        }
    }

    /// Give a keyed child its item. Has no effect on [`Self::Count`].
    #[must_use]
    pub fn item(self, value: Value) -> Self {
        match self {
            Self::Keyed { key, .. } => Self::Keyed {
                key,
                item: Some(value),
            },
            count @ Self::Count(_) => count,
        }
    }
}

/// Anything that can be spawned: one [`ChildSpec`] or an iterator of them.
pub trait IntoChildSpecs {
    /// The specs, in spawn order.
    fn into_child_specs(self) -> Vec<ChildSpec>;
}

impl IntoChildSpecs for ChildSpec {
    fn into_child_specs(self) -> Vec<ChildSpec> {
        vec![self]
    }
}

impl<I> IntoChildSpecs for I
where
    I: IntoIterator<Item = ChildSpec>,
{
    fn into_child_specs(self) -> Vec<ChildSpec> {
        self.into_iter().collect()
    }
}

/// The set a spawn created.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ChildSetHandle {
    /// [`ChildSet::set_id`](crate::ChildSet::set_id).
    pub id: String,
    /// Number of children in the set, skipped ones included.
    pub count: u32,
}

impl ChildSetHandle {
    /// [`ChildSet::set_id`](crate::ChildSet::set_id).
    pub fn id(&self) -> &str {
        &self.id
    }

    /// Number of children in the set.
    pub const fn count(&self) -> u32 {
        self.count
    }
}

/// Why a spawn wrote nothing. See [`ChrononError::SpawnRefused`](crate::ChrononError::SpawnRefused).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SpawnRefusal {
    /// No job has the child job's name.
    ChildJobMissing,
    /// The child job is paused.
    ChildJobDisabled,
    /// The child job's schedule isn't `Child` of the spawning run's job.
    NotAChildOfThisJob,
    /// More than [`MAX_CHILDREN`] children.
    OverCap,
    /// A spawn mixed [`ChildSpec::Count`] with keyed specs, or repeated a key.
    BadSpecs,
    /// A child's params template or run values failed; holds the error text, which names
    /// params and run values but never their contents.
    Template(String),
    /// A `FromItem` actor field is missing from a child's item.
    ActorMissing,
}

impl fmt::Display for SpawnRefusal {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::ChildJobMissing => f.write_str("child job not found"),
            Self::ChildJobDisabled => f.write_str("child job is paused"),
            Self::NotAChildOfThisJob => f.write_str("job is not a child of this run's job"),
            Self::OverCap => write!(f, "more than {MAX_CHILDREN} children"),
            Self::BadSpecs => f.write_str("specs mix count and keyed children, or repeat a key"),
            Self::Template(msg) => write!(f, "{msg}"),
            Self::ActorMissing => f.write_str("an item has no actor field"),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn item_only_applies_to_keyed() {
        assert_eq!(ChildSpec::count(2).item(json!(1)), ChildSpec::Count(2));
        assert_eq!(
            ChildSpec::keyed("k").item(json!({"a": 1})),
            ChildSpec::Keyed {
                key: "k".into(),
                item: Some(json!({"a": 1}))
            }
        );
    }

    #[test]
    fn vec_of_specs_keeps_order() {
        let specs = vec![ChildSpec::keyed("b"), ChildSpec::keyed("a")].into_child_specs();
        assert_eq!(specs[0], ChildSpec::keyed("b"));
    }
}
