//! Params templates: `{name}` placeholders in a job's params, filled from the run's
//! [`RunValues`] when the run is created.
//!
//! A job's params JSON can hold placeholders in any string. When a run is created, Chronon
//! resolves them against the run's values and stores the result on [`Run::params_json`]
//! (retries reuse it and never resolve again).
//!
//! | Rule | Template | Resolves to |
//! |------|----------|-------------|
//! | A string that is exactly one placeholder keeps the value's JSON type | `"{child.index}"` | `6` |
//! | Placeholders inside a longer string are written as text | `"{job.name}-{run.attempt}"` | `"nightly-2"` |
//! | `{{` and `}}` are literal braces | `"{{x}}"` | `"{x}"` |
//! | `parent.params.<name>`, `parent.output.<key>`, `child.item.<field>` take any key path | `"{child.item.user.id}"` | the field's value |
//!
//! [`Template::check`] refuses names that aren't in [`RUN_VALUE_NAMES`] and names the job's
//! [`JobShape`] can't have; [`Template::resolve`] refuses a name with no value for the run.
//! There is no default syntax: a missing value is an error. Errors name the param and the run
//! value, never a resolved value.
//!
//! [`Run::params_json`]: crate::Run::params_json
//!
//! # Examples
//!
//! ```
//! use chrono::Utc;
//! use chronon_core::{Job, JobShape, Run, RunValues, Template};
//! use serde_json::json;
//!
//! let job = Job::new("nightly", "cleanup");
//! let run = Run::for_job(&job.job_id, "cleanup", Utc::now());
//! let values = RunValues::from_run(&run, &job);
//!
//! let template = Template::parse(&json!({"tag": "{job.name}-{run.attempt}", "n": "{run.attempt}"}))?;
//! template.check(JobShape::of(&job))?;
//! assert_eq!(
//!     template.resolve(&values)?,
//!     json!({"tag": "nightly-1", "n": 1})
//! );
//! # Ok::<(), chronon_core::ChrononError>(())
//! ```

use serde::de::DeserializeOwned;
use serde_json::{Map, Value};

use crate::error::{ChrononError, Result, TemplateErrorReason};
use crate::models::{Job, ScheduleKind};
use crate::run_values::RunValues;

/// Every run value name a template or `#[bind]` can use, with what it means.
///
/// Entries ending in `.<name>`, `.<key>` or `.<field>` stand for any key path under that prefix.
pub const RUN_VALUE_NAMES: &[(&str, &str)] = &[
    ("run.id", "This run's id"),
    ("run.attempt", "Attempt number, starting at 1"),
    ("run.scheduled_for", "When the run was scheduled to execute"),
    (
        "run.started_at",
        "When execution started (code only; not available to templates)",
    ),
    (
        "run.trigger",
        "What enqueued the run: cron, run_once, manual, child, shard or retry",
    ),
    ("job.id", "The job's id"),
    ("job.name", "The job's name"),
    (
        "job.revision",
        "The job's revision when the run was created",
    ),
    (
        "job.concurrency",
        "The job's concurrency when the run was created",
    ),
    ("script.name", "The script the run executes"),
    ("root.run_id", "Run id at the top of this run's lineage"),
    ("root.job_name", "Job name at the top of this run's lineage"),
    (
        "depth",
        "Distance from the root run (0 for a top-level run)",
    ),
    ("parent.run_id", "The parent run's id"),
    ("parent.job_id", "The parent job's id"),
    ("parent.job_name", "The parent job's name"),
    ("parent.attempt", "The parent run's attempt number"),
    ("parent.scheduled_for", "When the parent run was scheduled"),
    ("parent.params.<name>", "A param of the parent run"),
    (
        "parent.output.<key>",
        "A value the parent published with set_output",
    ),
    ("child.index", "Zero-based position in the child set"),
    ("child.number", "One-based position in the child set"),
    ("child.count", "Number of children in the set"),
    ("child.key", "Key the parent gave this child"),
    ("child.item", "Item the parent gave this child"),
    (
        "child.item.<field>",
        "A field of the item the parent gave this child",
    ),
    ("child.set_id", "The child set's id"),
    ("shard.index", "Zero-based shard index"),
    ("shard.number", "One-based shard number"),
    (
        "shard.count",
        "Number of shards, when the end of the walk is known",
    ),
    ("shard.cursor_field", "Field the cursor walks"),
    ("shard.start", "First cursor value in the range (inclusive)"),
    ("shard.end", "End of the range (exclusive)"),
    ("shard.size", "Rows the shard covers"),
    (
        "shard.resume_from",
        "Where to resume: the last checkpoint, or the start on a first attempt",
    ),
];

/// Prefixes that take any key path after them.
const KEY_PATH_PREFIXES: [&str; 3] = ["parent.params.", "parent.output.", "child.item."];

/// Which run values a job's runs can have.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct JobShape {
    /// Runs are spawned as children of another run (`child.*` and `parent.*` exist).
    pub child: bool,
    /// Runs are shards of a sharded job (`shard.*` and `parent.*` exist).
    pub sharded: bool,
}

impl JobShape {
    /// The shape of `job`: a child job when its schedule is [`ScheduleKind::Child`], sharded when
    /// it has `sharding_json`.
    pub fn of(job: &Job) -> Self {
        Self {
            child: matches!(job.schedule_kind, ScheduleKind::Child { .. }),
            sharded: job.sharding_json.is_some(),
        }
    }
}

/// `true` when `name` is a run value name (shape not considered).
pub fn is_run_value_name(name: &str) -> bool {
    if KEY_PATH_PREFIXES.iter().any(|prefix| {
        name.strip_prefix(prefix)
            .is_some_and(|rest| !rest.is_empty())
    }) {
        return true;
    }
    RUN_VALUE_NAMES
        .iter()
        .any(|(known, _)| *known == name && !known.contains('<'))
}

#[derive(Debug, Clone, PartialEq)]
enum Part {
    Text(String),
    Value(String),
}

#[derive(Debug, Clone, PartialEq)]
enum Node {
    Literal(Value),
    Str { param: String, parts: Vec<Part> },
    Array(Vec<Self>),
    Object(Vec<(String, Self)>),
}

/// A job's params with their `{name}` placeholders parsed. See the [module docs](self).
#[derive(Debug, Clone, PartialEq)]
pub struct Template {
    root: Node,
    job_id: String,
}

impl Template {
    /// Parse every string in `params` for placeholders.
    ///
    /// # Errors
    ///
    /// [`ChrononError::Template`] with [`TemplateErrorReason::Malformed`] for an unclosed `{`, a
    /// stray `}`, or a name with characters other than letters, digits, `_`, `-` and `.`.
    pub fn parse(params: &Value) -> Result<Self> {
        Ok(Self {
            root: parse_node(params, "")?,
            job_id: String::new(),
        })
    }

    /// Parse `job`'s params, naming the job in errors (including a malformed placeholder).
    ///
    /// # Errors
    ///
    /// As [`Self::parse`].
    pub fn for_job(job: &Job) -> Result<Self> {
        Self::parse_for(&job.params_json, &job.job_id)
    }

    fn parse_for(params: &Value, job_id: &str) -> Result<Self> {
        match Self::parse(params) {
            Ok(template) => Ok(template.with_job_id(job_id)),
            Err(ChrononError::Template {
                param,
                name,
                reason,
                ..
            }) => Err(ChrononError::Template {
                job_id: job_id.to_string(),
                param,
                name,
                reason,
            }),
            Err(other) => Err(other),
        }
    }

    /// Name `job_id` in this template's errors.
    #[must_use]
    pub fn with_job_id(mut self, job_id: impl Into<String>) -> Self {
        self.job_id = job_id.into();
        self
    }

    /// `true` when the params hold no placeholders.
    pub fn is_literal(&self) -> bool {
        let mut names = Vec::new();
        collect_names(&self.root, &mut names);
        names.is_empty()
    }

    /// Refuse names outside [`RUN_VALUE_NAMES`] and names `shape` can't have.
    ///
    /// `child.*` needs a child job, `shard.*` a sharded job, `parent.*` either;
    /// `run.started_at` is never available to templates.
    ///
    /// # Errors
    ///
    /// [`ChrononError::Template`] with [`TemplateErrorReason::Unknown`] or
    /// [`TemplateErrorReason::NotForShape`].
    pub fn check(&self, shape: JobShape) -> Result<()> {
        let mut names = Vec::new();
        collect_names(&self.root, &mut names);
        for (param, name) in names {
            if !is_run_value_name(name) {
                return Err(self.error(param, name, TemplateErrorReason::Unknown));
            }
            let allowed = match name.split('.').next().unwrap_or_default() {
                "parent" => shape.child || shape.sharded,
                "child" => shape.child,
                "shard" => shape.sharded,
                _ => name != "run.started_at",
            };
            if !allowed {
                return Err(self.error(param, name, TemplateErrorReason::NotForShape));
            }
        }
        Ok(())
    }

    /// Fill every placeholder from `values`.
    ///
    /// # Errors
    ///
    /// [`ChrononError::Template`] with [`TemplateErrorReason::Missing`] when a name has no value
    /// for this run, or [`TemplateErrorReason::Unknown`] for a name outside the catalog.
    pub fn resolve(&self, values: &RunValues) -> Result<Value> {
        if self.is_literal() {
            return Ok(literal_value(&self.root));
        }
        let tree = serde_json::to_value(values)?;
        self.resolve_node(&self.root, &tree)
    }

    fn resolve_node(&self, node: &Node, tree: &Value) -> Result<Value> {
        match node {
            Node::Literal(value) => Ok(value.clone()),
            Node::Array(items) => items
                .iter()
                .map(|item| self.resolve_node(item, tree))
                .collect::<Result<Vec<_>>>()
                .map(Value::Array),
            Node::Object(entries) => {
                let mut map = Map::with_capacity(entries.len());
                for (key, item) in entries {
                    map.insert(key.clone(), self.resolve_node(item, tree)?);
                }
                Ok(Value::Object(map))
            }
            Node::Str { param, parts } => {
                if let [Part::Value(name)] = parts.as_slice() {
                    return self.value_for(param, name, tree);
                }
                let mut out = String::new();
                for part in parts {
                    match part {
                        Part::Text(text) => out.push_str(text),
                        Part::Value(name) => match self.value_for(param, name, tree)? {
                            Value::String(s) => out.push_str(&s),
                            other => out.push_str(&other.to_string()),
                        },
                    }
                }
                Ok(Value::String(out))
            }
        }
    }

    fn value_for(&self, param: &str, name: &str, tree: &Value) -> Result<Value> {
        if !is_run_value_name(name) {
            return Err(self.error(param, name, TemplateErrorReason::Unknown));
        }
        lookup_path(tree, name).ok_or_else(|| self.error(param, name, TemplateErrorReason::Missing))
    }

    fn error(&self, param: &str, name: &str, reason: TemplateErrorReason) -> ChrononError {
        ChrononError::Template {
            job_id: self.job_id.clone(),
            param: param.to_string(),
            name: name.to_string(),
            reason,
        }
    }
}

/// Fill a new top-level run's values and resolve `params` into it.
///
/// Builds [`RunValues::top_level`] for `run`, stores it on [`Run::run_values_json`], then
/// resolves `params` (usually [`Job::params_json`]) and stores the result on
/// [`Run::params_json`]. Called wherever a run is created, except retries, which copy the
/// first attempt's values.
///
/// [`Run::run_values_json`]: crate::Run::run_values_json
/// [`Run::params_json`]: crate::Run::params_json
///
/// # Errors
///
/// [`ChrononError::Template`] when `params` is malformed or names a value the run doesn't have.
/// `run` is left with its values stored and its params unchanged.
pub fn fill_new_run(
    run: &mut crate::Run,
    job: &Job,
    trigger: crate::RunTrigger,
    params: &Value,
) -> Result<()> {
    let values = RunValues::top_level(run, job, trigger);
    run.run_values_json = serde_json::to_value(&values)?;
    run.params_json = Template::parse_for(params, &job.job_id)?.resolve(&values)?;
    Ok(())
}

/// Decode run value `name` into `T` for the script parameter `param` (`#[bind("name")]`).
///
/// Used by the code `#[chronon::script]` generates; scripts don't call it directly.
///
/// # Errors
///
/// [`ChrononError::Template`] with [`TemplateErrorReason::Unknown`] for a name outside the
/// catalog, [`TemplateErrorReason::Missing`] when the run has no value for it, or
/// [`TemplateErrorReason::WrongType`] when the value doesn't decode into `T`.
pub fn bind<T: DeserializeOwned>(values: &RunValues, param: &str, name: &str) -> Result<T> {
    let error = |reason| ChrononError::Template {
        job_id: values.job.id.clone(),
        param: param.to_string(),
        name: name.to_string(),
        reason,
    };
    if !is_run_value_name(name) {
        return Err(error(TemplateErrorReason::Unknown));
    }
    let value = values
        .lookup(name)
        .ok_or_else(|| error(TemplateErrorReason::Missing))?;
    serde_json::from_value(value).map_err(|_| error(TemplateErrorReason::WrongType))
}

impl RunValues {
    /// The value of run value `name` (`run.attempt`, `child.item.user.id`), or `None` when this
    /// run has none.
    ///
    /// # Examples
    ///
    /// ```
    /// use chrono::Utc;
    /// use chronon_core::{Job, Run, RunValues};
    ///
    /// let job = Job::new("nightly", "cleanup");
    /// let run = Run::for_job(&job.job_id, "cleanup", Utc::now());
    /// let values = RunValues::from_run(&run, &job);
    /// assert_eq!(values.lookup("run.attempt"), Some(serde_json::json!(1)));
    /// assert_eq!(values.lookup("child.index"), None);
    /// ```
    pub fn lookup(&self, name: &str) -> Option<Value> {
        let tree = serde_json::to_value(self).ok()?;
        lookup_path(&tree, name)
    }
}

fn lookup_path(tree: &Value, name: &str) -> Option<Value> {
    let mut current = tree;
    for segment in name.split('.') {
        current = match current {
            Value::Object(map) => map.get(segment)?,
            Value::Array(items) => items.get(segment.parse::<usize>().ok()?)?,
            _ => return None,
        };
    }
    (!current.is_null()).then(|| current.clone())
}

fn child_param(parent: &str, key: &str) -> String {
    if parent.is_empty() {
        key.to_string()
    } else {
        format!("{parent}.{key}")
    }
}

fn parse_node(value: &Value, param: &str) -> Result<Node> {
    Ok(match value {
        Value::String(s) => {
            let parts = parse_string(s, param)?;
            if parts.iter().all(|part| matches!(part, Part::Text(_))) && !s.contains(['{', '}']) {
                Node::Literal(value.clone())
            } else {
                Node::Str {
                    param: param.to_string(),
                    parts,
                }
            }
        }
        Value::Array(items) => Node::Array(
            items
                .iter()
                .enumerate()
                .map(|(i, item)| parse_node(item, &child_param(param, &i.to_string())))
                .collect::<Result<_>>()?,
        ),
        Value::Object(map) => Node::Object(
            map.iter()
                .map(|(key, item)| Ok((key.clone(), parse_node(item, &child_param(param, key))?)))
                .collect::<Result<_>>()?,
        ),
        other => Node::Literal(other.clone()),
    })
}

fn malformed(param: &str, text: &str) -> ChrononError {
    ChrononError::Template {
        job_id: String::new(),
        param: param.to_string(),
        name: text.chars().take(64).collect(),
        reason: TemplateErrorReason::Malformed,
    }
}

fn valid_name(name: &str) -> bool {
    !name.is_empty()
        && name.split('.').all(|segment| {
            !segment.is_empty()
                && segment
                    .chars()
                    .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '-')
        })
}

fn parse_string(s: &str, param: &str) -> Result<Vec<Part>> {
    let mut parts = Vec::new();
    let mut text = String::new();
    let mut chars = s.char_indices().peekable();
    while let Some((start, c)) = chars.next() {
        match c {
            '{' if chars.peek().is_some_and(|(_, next)| *next == '{') => {
                chars.next();
                text.push('{');
            }
            '{' => {
                let rest = &s[start + 1..];
                let Some(end) = rest.find('}') else {
                    return Err(malformed(param, &s[start..]));
                };
                let name = &rest[..end];
                if !valid_name(name) {
                    return Err(malformed(param, &s[start..=start + end + 1]));
                }
                if !text.is_empty() {
                    parts.push(Part::Text(std::mem::take(&mut text)));
                }
                parts.push(Part::Value(name.to_string()));
                for _ in 0..=name.chars().count() {
                    chars.next();
                }
            }
            '}' if chars.peek().is_some_and(|(_, next)| *next == '}') => {
                chars.next();
                text.push('}');
            }
            '}' => return Err(malformed(param, "}")),
            other => text.push(other),
        }
    }
    if !text.is_empty() {
        parts.push(Part::Text(text));
    }
    Ok(parts)
}

fn collect_names<'a>(node: &'a Node, out: &mut Vec<(&'a str, &'a str)>) {
    match node {
        Node::Literal(_) => {}
        Node::Str { param, parts } => {
            for part in parts {
                if let Part::Value(name) = part {
                    out.push((param, name));
                }
            }
        }
        Node::Array(items) => items.iter().for_each(|item| collect_names(item, out)),
        Node::Object(entries) => entries
            .iter()
            .for_each(|(_, item)| collect_names(item, out)),
    }
}

fn literal_value(node: &Node) -> Value {
    match node {
        Node::Literal(value) => value.clone(),
        Node::Str { parts, .. } => Value::String(
            parts
                .iter()
                .map(|part| match part {
                    Part::Text(text) | Part::Value(text) => text.as_str(),
                })
                .collect(),
        ),
        Node::Array(items) => Value::Array(items.iter().map(literal_value).collect()),
        Node::Object(entries) => Value::Object(
            entries
                .iter()
                .map(|(key, item)| (key.clone(), literal_value(item)))
                .collect(),
        ),
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used)]

    use super::*;
    use crate::run_values::{ChildValues, ParentValues};
    use crate::Run;
    use chrono::Utc;
    use serde_json::json;

    fn top_level() -> RunValues {
        let mut job = Job::new("nightly", "cleanup");
        job.current_revision = 3;
        let mut run = Run::for_job(&job.job_id, "cleanup", Utc::now());
        run.attempt = 2;
        RunValues::from_run(&run, &job)
    }

    fn child() -> RunValues {
        let mut values = top_level();
        values.depth = 1;
        values.parent = Some(ParentValues {
            run_id: "p-run".into(),
            job_id: "p-job".into(),
            job_name: "parent".into(),
            attempt: 1,
            scheduled_for: Utc::now(),
            params: json!({"region": "eu", "nested": {"a": [10, 20]}})
                .as_object()
                .cloned()
                .unwrap(),
            output: json!({"batch": "b-7"}).as_object().cloned().unwrap(),
        });
        values.child = Some(ChildValues {
            index: 6,
            number: 7,
            count: 10,
            key: None,
            item: Some(json!({"user": {"id": 42}, "tags": ["x"]})),
            set_id: "set-1".into(),
        });
        values
    }

    #[allow(clippy::needless_pass_by_value)]
    fn resolve(params: Value, values: &RunValues) -> Result<Value> {
        Template::parse(&params)?.resolve(values)
    }

    fn reason(err: ChrononError) -> TemplateErrorReason {
        match err {
            ChrononError::Template { reason, .. } => reason,
            other => panic!("expected a template error, got {other:?}"),
        }
    }

    const CHILD: JobShape = JobShape {
        child: true,
        sharded: false,
    };

    #[test]
    fn whole_placeholder_keeps_json_type() {
        let out = resolve(
            json!({"i": "{child.index}", "item": "{child.item}"}),
            &child(),
        )
        .unwrap();
        assert_eq!(out["i"], json!(6));
        assert_eq!(out["item"], json!({"user": {"id": 42}, "tags": ["x"]}));
    }

    #[test]
    fn placeholders_in_longer_strings_interpolate_as_text() {
        let out = resolve(json!({"tag": "{job.name}-{run.attempt}"}), &top_level()).unwrap();
        assert_eq!(out["tag"], json!("nightly-2"));
    }

    #[test]
    fn double_braces_are_literal() {
        let out = resolve(
            json!({"a": "{{x}}", "b": "{{{run.attempt}}}", "c": "}}"}),
            &top_level(),
        )
        .unwrap();
        assert_eq!(out["a"], json!("{x}"));
        assert_eq!(out["b"], json!("{2}"));
        assert_eq!(out["c"], json!("}"));
    }

    #[test]
    fn literal_params_pass_through_unchanged() {
        let params = json!({"n": 3, "list": [true, null, "plain"], "o": {"k": "v"}});
        let template = Template::parse(&params).unwrap();
        assert!(template.is_literal());
        assert_eq!(template.resolve(&top_level()).unwrap(), params);
    }

    #[test]
    fn nested_and_array_params_resolve() {
        let out = resolve(
            json!({"o": {"list": ["{run.attempt}", "id={job.revision}"]}}),
            &top_level(),
        )
        .unwrap();
        assert_eq!(out, json!({"o": {"list": [2, "id=3"]}}));
    }

    #[test]
    fn key_paths_reach_into_parent_and_item() {
        let out = resolve(
            json!({
                "user": "{child.item.user.id}",
                "tag": "{child.item.tags.0}",
                "deep": "{parent.params.nested.a.1}",
                "batch": "{parent.output.batch}",
                "region": "r-{parent.params.region}",
            }),
            &child(),
        )
        .unwrap();
        assert_eq!(out["user"], json!(42));
        assert_eq!(out["tag"], json!("x"));
        assert_eq!(out["deep"], json!(20));
        assert_eq!(out["batch"], json!("b-7"));
        assert_eq!(out["region"], json!("r-eu"));
    }

    #[test]
    fn malformed_placeholders_fail_parse() {
        for bad in [
            "{run.attempt",
            "a}b",
            "{}",
            "{run..id}",
            "{a b}",
            "{\"k\": 1}",
        ] {
            let err = Template::parse(&json!({"p": bad})).unwrap_err();
            assert_eq!(reason(err), TemplateErrorReason::Malformed, "{bad}");
        }
    }

    #[test]
    fn check_refuses_unknown_names() {
        for name in [
            "{nope}",
            "{run}",
            "{child.items}",
            "{parent.params}",
            "{run.id.x}",
        ] {
            let template = Template::parse(&json!({"p": name})).unwrap();
            assert_eq!(
                reason(template.check(CHILD).unwrap_err()),
                TemplateErrorReason::Unknown,
                "{name}"
            );
        }
    }

    #[test]
    fn check_refuses_names_the_shape_cannot_have() {
        let cron = JobShape::default();
        let sharded = JobShape {
            child: false,
            sharded: true,
        };
        let cases = [
            ("{child.index}", cron, false),
            ("{child.index}", sharded, false),
            ("{child.index}", CHILD, true),
            ("{parent.run_id}", cron, false),
            ("{parent.run_id}", CHILD, true),
            ("{parent.output.k}", sharded, true),
            ("{shard.start}", CHILD, false),
            ("{shard.start}", sharded, true),
            ("{run.started_at}", CHILD, false),
            ("{run.attempt}", cron, true),
            ("{depth}", cron, true),
        ];
        for (name, shape, ok) in cases {
            let result = Template::parse(&json!({"p": name})).unwrap().check(shape);
            if ok {
                result.unwrap();
            } else {
                assert_eq!(
                    reason(result.unwrap_err()),
                    TemplateErrorReason::NotForShape,
                    "{name}"
                );
            }
        }
    }

    #[test]
    fn missing_value_at_resolve_names_param_and_job() {
        let err = Template::parse(&json!({"o": {"k": "x-{child.key}"}}))
            .unwrap()
            .with_job_id("job-1")
            .resolve(&child())
            .unwrap_err();
        match err {
            ChrononError::Template {
                job_id,
                param,
                name,
                reason,
            } => {
                assert_eq!(job_id, "job-1");
                assert_eq!(param, "o.k");
                assert_eq!(name, "child.key");
                assert_eq!(reason, TemplateErrorReason::Missing);
            }
            other => panic!("unexpected {other:?}"),
        }
        let err = resolve(json!({"p": "{child.index}"}), &top_level()).unwrap_err();
        assert_eq!(reason(err), TemplateErrorReason::Missing);
        let err = resolve(json!({"p": "{parent.output.absent}"}), &child()).unwrap_err();
        assert_eq!(reason(err), TemplateErrorReason::Missing);
    }

    #[test]
    fn errors_never_echo_resolved_values() {
        let mut values = child();
        values
            .parent
            .as_mut()
            .unwrap()
            .output
            .insert("secret".into(), json!("hunter2"));
        let err = resolve(json!({"p": "{parent.output.secret}-{child.key}"}), &values).unwrap_err();
        assert!(!err.to_string().contains("hunter2"));
    }

    #[test]
    fn bind_decodes_typed_values() {
        let values = child();
        let attempt: u32 = bind(&values, "attempt", "run.attempt").unwrap();
        assert_eq!(attempt, 2);
        let id: u64 = bind(&values, "id", "child.item.user.id").unwrap();
        assert_eq!(id, 42);
        assert_eq!(
            reason(bind::<u32>(&values, "k", "child.key").unwrap_err()),
            TemplateErrorReason::Missing
        );
        assert_eq!(
            reason(bind::<u32>(&values, "n", "job.name").unwrap_err()),
            TemplateErrorReason::WrongType
        );
        assert_eq!(
            reason(bind::<u32>(&values, "n", "nope").unwrap_err()),
            TemplateErrorReason::Unknown
        );
    }

    #[test]
    fn catalog_names_are_known() {
        for (name, _) in RUN_VALUE_NAMES {
            let concrete = name
                .replace("<name>", "x")
                .replace("<key>", "x")
                .replace("<field>", "x");
            assert!(is_run_value_name(&concrete), "{name}");
        }
        assert!(!is_run_value_name("parent.params."));
    }

    #[test]
    fn fill_new_run_stores_values_and_resolved_params() {
        let mut job = Job::new("nightly", "cleanup");
        job.params_json = json!({"tag": "{job.name}-{run.attempt}", "keep": 1});
        let mut run = Run::for_job(&job.job_id, "cleanup", Utc::now());
        let params = job.params_json.clone();
        fill_new_run(&mut run, &job, crate::RunTrigger::Cron, &params).unwrap();
        assert_eq!(run.params_json, json!({"tag": "nightly-1", "keep": 1}));
        let values = RunValues::for_run(&run, &job).unwrap();
        assert_eq!(values.run.trigger, crate::RunTrigger::Cron);

        let bad = json!({"p": "{child.index"});
        let err = fill_new_run(&mut run, &job, crate::RunTrigger::Manual, &bad).unwrap_err();
        assert!(matches!(err, ChrononError::Template { ref job_id, .. } if *job_id == job.job_id));
    }

    #[test]
    fn job_shape_follows_schedule_and_sharding() {
        let mut job = Job::new("j", "s");
        assert_eq!(JobShape::of(&job), JobShape::default());
        job.sharding_json = Some(json!({}));
        assert!(JobShape::of(&job).sharded);
    }
}
