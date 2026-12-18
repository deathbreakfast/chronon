//! `#[bind("...")]` parameters are filled from the run's values unless the job's params set them.

#![allow(
    missing_docs,
    clippy::expect_used,
    clippy::unwrap_used,
    clippy::unused_async
)]

use std::sync::atomic::{AtomicU32, Ordering};

use chrono::Utc;
use chronon_core::{
    ChrononError, ContextFactory, Job, JsonScriptContextFactory, Run, RunValues, ScriptContext,
    TemplateErrorReason,
};
use chronon_executor::ScriptDescriptor;
use chronon_runtime::RunScope;
use serde_json::{json, Value};

static SEEN_ATTEMPT: AtomicU32 = AtomicU32::new(0);
static SEEN_LIMIT: AtomicU32 = AtomicU32::new(0);

#[chronon_macros::script(name = "bind_attempt_probe")]
async fn bind_attempt_probe(
    ctx: Box<dyn ScriptContext>,
    #[bind("run.attempt")] attempt: u32,
    limit: u32,
) -> chronon_core::Result<()> {
    let _ = ctx;
    SEEN_ATTEMPT.store(attempt, Ordering::SeqCst);
    SEEN_LIMIT.store(limit, Ordering::SeqCst);
    Ok(())
}

#[chronon_macros::script(name = "bind_child_probe")]
async fn bind_child_probe(
    ctx: Box<dyn ScriptContext>,
    #[bind("child.index")] index: u32,
) -> chronon_core::Result<()> {
    let _ = (ctx, index);
    Ok(())
}

fn descriptor(name: &str) -> &'static ScriptDescriptor {
    quark::inventory::iter::<ScriptDescriptor>
        .into_iter()
        .find(|d| d.name == name)
        .expect("script registered")
}

fn ctx_at_attempt(attempt: i32) -> Box<dyn ScriptContext> {
    let job = Job::new("bind-job", "bind_attempt_probe");
    let mut run = Run::for_job(&job.job_id, "bind_attempt_probe", Utc::now());
    run.attempt = attempt;
    let host = JsonScriptContextFactory.build(&json!({})).unwrap();
    Box::new(RunScope::new(host, RunValues::from_run(&run, &job)))
}

async fn invoke(
    name: &str,
    ctx: Box<dyn ScriptContext>,
    params: Value,
) -> chronon_core::Result<()> {
    (descriptor(name).invoke)(ctx, params).await
}

#[tokio::test]
async fn bound_param_takes_the_run_value_and_a_job_param_overrides_it() {
    invoke("bind_attempt_probe", ctx_at_attempt(2), json!({"limit": 5}))
        .await
        .unwrap();
    assert_eq!(SEEN_ATTEMPT.load(Ordering::SeqCst), 2);
    assert_eq!(SEEN_LIMIT.load(Ordering::SeqCst), 5);

    invoke(
        "bind_attempt_probe",
        ctx_at_attempt(2),
        json!({"limit": 5, "attempt": 9}),
    )
    .await
    .unwrap();
    assert_eq!(SEEN_ATTEMPT.load(Ordering::SeqCst), 9);
}

#[tokio::test]
async fn missing_run_value_is_a_template_error() {
    let err = invoke("bind_child_probe", ctx_at_attempt(1), json!({}))
        .await
        .unwrap_err();
    assert!(matches!(
        err,
        ChrononError::Template {
            reason: TemplateErrorReason::Missing,
            ..
        }
    ));
}

#[test]
fn signature_marks_bound_params() {
    let signature: Value = serde_json::from_str(descriptor("bind_attempt_probe").signature_json)
        .expect("signature json");
    assert_eq!(
        signature,
        json!({"attempt": {"type": "u32", "bind": "run.attempt"}, "limit": "u32"})
    );
}

#[test]
fn params_struct_keeps_bound_field_optional() {
    let params = BindAttemptProbeParams {
        attempt: None,
        limit: 3,
    };
    assert_eq!(serde_json::to_value(&params).unwrap(), json!({"limit": 3}));
}
