//! Cursor sources for sharded jobs.
//!
//! A sharded job walks one field in ranges. Chronon doesn't read the host's data itself: the
//! host registers a [`CursorSource`] per field on the runtime builder
//! (`ChrononBuilder::cursor_source`), and Chronon asks it for the field's first and last values
//! when a sharded run starts, and whether the field is indexed when the job is saved.

use std::collections::HashMap;
use std::sync::Arc;

use async_trait::async_trait;
use serde_json::Value;

use crate::error::{ChrononError, Result};
use crate::models::Job;

/// Reads the bounds of a cursor field for sharded jobs.
///
/// Products implement this over their own storage. A source can serve several fields; it's
/// registered once per field name.
///
/// # Examples
///
/// ```
/// use async_trait::async_trait;
/// use chronon_core::{CursorSource, Result};
/// use serde_json::{json, Value};
///
/// struct PhotoIds;
///
/// #[async_trait]
/// impl CursorSource for PhotoIds {
///     async fn bounds(&self, _field: &str) -> Result<Option<(Value, Value)>> {
///         Ok(Some((json!(1), json!(23_000))))
///     }
///     fn is_indexed(&self, field: &str) -> bool {
///         field == "Photo.id"
///     }
/// }
/// ```
#[async_trait]
pub trait CursorSource: Send + Sync {
    /// Lowest and highest values of `field`, in that order, whichever way the job walks it.
    /// `None` when there are no rows.
    ///
    /// Chronon cuts ranges by value, so both bounds must be integers.
    async fn bounds(&self, field: &str) -> Result<Option<(Value, Value)>>;

    /// Whether `field` is indexed. Saving a sharded job over an unindexed field fails.
    fn is_indexed(&self, field: &str) -> bool;
}

/// One registered cursor field as a form shows it: whether it's indexed and the values it
/// holds today.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct CursorFieldInfo {
    /// Field name, such as `Photo.id`.
    pub field: String,
    /// Whether the field is indexed. Saving a sharded job over an unindexed field fails.
    pub indexed: bool,
    /// Lowest and highest values today, or `None` when there are no rows.
    pub bounds: Option<(Value, Value)>,
}

/// Cursor sources by field name, as registered on the runtime builder.
#[derive(Clone, Default)]
pub struct CursorSources {
    sources: HashMap<String, Arc<dyn CursorSource>>,
}

impl std::fmt::Debug for CursorSources {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let mut fields: Vec<&String> = self.sources.keys().collect();
        fields.sort();
        f.debug_struct("CursorSources")
            .field("fields", &fields)
            .finish_non_exhaustive()
    }
}

impl CursorSources {
    /// No sources.
    pub fn new() -> Self {
        Self::default()
    }

    /// Register `source` for `field`, replacing any earlier one.
    pub fn insert(&mut self, field: impl Into<String>, source: Arc<dyn CursorSource>) {
        self.sources.insert(field.into(), source);
    }

    /// Source registered for `field`.
    pub fn get(&self, field: &str) -> Option<&Arc<dyn CursorSource>> {
        self.sources.get(field)
    }

    /// Registered field names, sorted.
    pub fn fields(&self) -> Vec<&str> {
        let mut fields: Vec<&str> = self.sources.keys().map(String::as_str).collect();
        fields.sort_unstable();
        fields
    }

    /// Every registered field with whether it's indexed and its bounds today, sorted by field.
    ///
    /// # Errors
    ///
    /// The first error a source returns from [`CursorSource::bounds`].
    pub async fn describe(&self) -> Result<Vec<CursorFieldInfo>> {
        let mut out = Vec::with_capacity(self.sources.len());
        for field in self.fields() {
            let Some(source) = self.get(field) else {
                continue;
            };
            out.push(CursorFieldInfo {
                field: field.to_string(),
                indexed: source.is_indexed(field),
                bounds: source.bounds(field).await?,
            });
        }
        Ok(out)
    }

    /// Check that a sharded job can be walked. Jobs that aren't sharded pass.
    ///
    /// # Errors
    ///
    /// - [`ChrononError::ParamError`] when `sharding_json` doesn't decode or `rows_per_shard` is 0.
    /// - [`ChrononError::Cursor`] when no source is registered for the field, or the source
    ///   says the field isn't indexed.
    pub fn validate(&self, job: &Job) -> Result<()> {
        let Some(sharding) = job.sharding()? else {
            return Ok(());
        };
        if sharding.rows_per_shard == 0 {
            return Err(ChrononError::ParamError(format!(
                "job {} has rows_per_shard = 0",
                job.job_id
            )));
        }
        let field = &sharding.cursor.field;
        let cursor_err = |reason: &str| ChrononError::Cursor {
            job_id: job.job_id.clone(),
            field: field.clone(),
            reason: reason.to_string(),
        };
        let Some(source) = self.get(field) else {
            return Err(cursor_err("no cursor source is registered for this field"));
        };
        if !source.is_indexed(field) {
            return Err(cursor_err("the field isn't indexed"));
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used)]

    use super::*;
    use crate::models::{Cursor, CursorOrder, OnShardFailure, Sharding};
    use serde_json::json;

    struct Fixed {
        indexed: bool,
    }

    #[async_trait]
    impl CursorSource for Fixed {
        async fn bounds(&self, _field: &str) -> Result<Option<(Value, Value)>> {
            Ok(Some((json!(1), json!(10))))
        }
        fn is_indexed(&self, _field: &str) -> bool {
            self.indexed
        }
    }

    fn sharded(field: &str, rows: u32) -> Job {
        let mut job = Job::new("j", "s");
        job.set_sharding(&Sharding {
            cursor: Cursor {
                field: field.into(),
                order: CursorOrder::Ascending,
            },
            rows_per_shard: rows,
            checkpoint_every: 0,
            on_shard_failure: OnShardFailure::Continue,
        });
        job
    }

    #[test]
    fn fields_are_sorted() {
        let mut sources = CursorSources::new();
        sources.insert("Photo.uploaded_at", Arc::new(Fixed { indexed: false }));
        sources.insert("Photo.id", Arc::new(Fixed { indexed: true }));
        assert_eq!(sources.fields(), vec!["Photo.id", "Photo.uploaded_at"]);
    }

    #[tokio::test]
    async fn describe_reports_index_and_bounds() {
        let mut sources = CursorSources::new();
        sources.insert("Photo.uploaded_at", Arc::new(Fixed { indexed: false }));
        sources.insert("Photo.id", Arc::new(Fixed { indexed: true }));
        let fields = sources.describe().await.unwrap();
        assert_eq!(
            fields,
            vec![
                CursorFieldInfo {
                    field: "Photo.id".into(),
                    indexed: true,
                    bounds: Some((json!(1), json!(10))),
                },
                CursorFieldInfo {
                    field: "Photo.uploaded_at".into(),
                    indexed: false,
                    bounds: Some((json!(1), json!(10))),
                },
            ]
        );
    }

    #[test]
    fn unsharded_job_passes() {
        assert!(CursorSources::new().validate(&Job::new("j", "s")).is_ok());
    }

    #[test]
    fn indexed_field_passes() {
        let mut sources = CursorSources::new();
        sources.insert("Photo.id", Arc::new(Fixed { indexed: true }));
        assert!(sources.validate(&sharded("Photo.id", 10)).is_ok());
    }

    #[test]
    fn missing_source_is_cursor_error() {
        let err = CursorSources::new()
            .validate(&sharded("Photo.id", 10))
            .unwrap_err();
        assert!(matches!(err, ChrononError::Cursor { ref field, .. } if field == "Photo.id"));
    }

    #[test]
    fn unindexed_field_is_cursor_error() {
        let mut sources = CursorSources::new();
        sources.insert("Photo.taken_at", Arc::new(Fixed { indexed: false }));
        let err = sources
            .validate(&sharded("Photo.taken_at", 10))
            .unwrap_err();
        assert!(
            matches!(err, ChrononError::Cursor { ref reason, .. } if reason.contains("indexed"))
        );
    }

    #[test]
    fn zero_rows_per_shard_is_param_error() {
        let mut sources = CursorSources::new();
        sources.insert("Photo.id", Arc::new(Fixed { indexed: true }));
        assert!(matches!(
            sources.validate(&sharded("Photo.id", 0)),
            Err(ChrononError::ParamError(_))
        ));
    }

    #[test]
    fn bad_sharding_json_is_param_error() {
        let mut job = Job::new("j", "s");
        job.sharding_json = Some(json!({"cursor": 3}));
        assert!(matches!(
            CursorSources::new().validate(&job),
            Err(ChrononError::ParamError(_))
        ));
    }
}
