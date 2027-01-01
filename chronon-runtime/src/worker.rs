//! Worker loop: claim queued runs and execute scripts.

use std::sync::Arc;
use std::time::Duration;

use chrono::Utc;
use chronon_core::models::{RunStatus, Worker, WorkerStatus};
use chronon_core::store::SchedulerStore;
use chronon_core::{ChrononError, ContextFactory, CursorSources, RunTrigger, RunValues};
use chronon_executor::{execute_script, ExecuteScriptOutcome, ExecuteScriptRequest, Executor};
use chronon_scheduler::{
    run_worker_lease_renew_secs, run_worker_lease_ttl_secs, worker_concurrency_from_env,
};
use chronon_telemetry::TelemetrySink;
use tokio::sync::Notify;
use tokio::time::{sleep, timeout};
use tracing::{warn, Instrument};

use crate::env::env_flag;
use crate::lease_guard::AbortOnDrop;
use crate::reclaim::run_reclaim_loop;
use crate::retry::finalize_failed_run;
use crate::run_scope::{OutputSink, RunScopeFactory};
use crate::sharding;

fn worker_row_id(worker_id: &str) -> String {
    let mut s: String = worker_id
        .chars()
        .map(|c| if c.is_alphanumeric() { c } else { '_' })
        .take(200)
        .collect();
    if s.is_empty() {
        s = "worker".to_string();
    }
    s
}

async fn warn_update_run(
    store: &Arc<dyn SchedulerStore>,
    run: &chronon_core::models::Run,
    msg: &str,
) {
    if let Err(e) = store.update_run(run).await {
        warn!(run_id = %run.run_id, error = %e, "{msg}");
    }
}

/// Execute a script in a supervised task so handler panics become [`RunStatus::Failed`].
///
/// The host context factory is wrapped so the script's context answers
/// [`ScriptContext::run`](chronon_core::ScriptContext::run) with `run_values`.
async fn execute_script_catch_panic(
    executor: &Executor,
    sink: &OutputSink,
    run: &chronon_core::models::Run,
    run_values: RunValues,
    job_name: String,
) -> ExecuteScriptOutcome {
    let script_name = run.script_name.clone();
    let actor_json = run.actor_json.clone();
    let params_json = run.params_json.clone();
    let run_id = run.run_id.clone();
    let registry = Arc::clone(&executor.registry);
    let context_factory: Arc<dyn ContextFactory> = Arc::new(RunScopeFactory::new(
        Arc::clone(&executor.context_factory),
        run_values,
        Some(sink.clone()),
    ));
    let telemetry = Arc::clone(&executor.telemetry);
    let run_id_log = run_id.clone();
    match tokio::spawn(async move {
        execute_script(ExecuteScriptRequest {
            registry: &registry,
            context_factory: &context_factory,
            telemetry: &telemetry,
            script_name: &script_name,
            actor_json: &actor_json,
            params_json,
            job_name: &job_name,
            run_id: &run_id,
        })
        .await
    })
    .await
    {
        Ok(outcome) => outcome,
        Err(join_err) if join_err.is_panic() => {
            warn!(run_id = %run_id_log, "handler panicked");
            ExecuteScriptOutcome {
                result: Err(ChrononError::Internal("handler panicked".into())),
                logs: chronon_telemetry::CapturedLogs::default(),
            }
        }
        Err(_) => ExecuteScriptOutcome {
            result: Err(ChrononError::Internal("handler task cancelled".into())),
            logs: chronon_telemetry::CapturedLogs::default(),
        },
    }
}

/// Decode the values handed to the run's script. When they don't decode, the run fails
/// (and is persisted) instead of running with made-up values.
///
/// Stored values are written when a run is created and copied onto its retries, so the
/// run's own id, attempt and start time are filled in here, and a shard's `resume_from` is
/// pointed at its latest checkpoint.
async fn run_values_or_fail(
    store: &Arc<dyn SchedulerStore>,
    run: &mut chronon_core::models::Run,
    job: &chronon_core::models::Job,
) -> Option<RunValues> {
    let decoded = RunValues::for_run(run, job);
    let decoded = match decoded {
        Ok(mut values) => sharding::refresh_resume_from(store, run, &mut values)
            .await
            .map(|()| values),
        Err(e) => Err(e),
    };
    match decoded {
        Ok(mut values) => {
            values.run.id.clone_from(&run.run_id);
            values.run.attempt = u32::try_from(run.attempt).unwrap_or(1);
            values.run.scheduled_for = run.scheduled_for;
            values.run.started_at = run.started_at;
            if run.attempt > 1 {
                values.run.trigger = RunTrigger::Retry;
            }
            Some(values)
        }
        Err(e) => {
            warn!(run_id = %run.run_id, error = %e, "run values did not decode");
            run.fail(e.to_string());
            warn_update_run(store, run, "failed to persist run-values failure").await;
            None
        }
    }
}

/// Whether `run` is one shard of a sharded job's set.
fn is_shard_run(run: &chronon_core::models::Run, job: &chronon_core::models::Job) -> bool {
    job.sharding_json.is_some() && run.child_set_id.is_some()
}

/// Get a claimed run ready for its script: the run values it sees. Returns `None` when the script must not run: the run started a shard
/// set instead (a sharded job's own run), or its values didn't decode (the run is failed).
async fn prepare_script(
    store: &Arc<dyn SchedulerStore>,
    cursor_sources: &CursorSources,
    run: &mut chronon_core::models::Run,
    job: &chronon_core::models::Job,
) -> Option<RunValues> {
    if job.sharding_json.is_some() && run.child_set_id.is_none() {
        sharding::start_set(store, cursor_sources, run, job).await;
        return None;
    }
    let Some(run_values) = run_values_or_fail(store, run, job).await else {
        if is_shard_run(run, job) {
            sharding::before_final_failure(store, run, job).await;
            sharding::on_shard_done(store, run, job).await;
        }
        return None;
    };
    Some(run_values)
}

/// Save a successful run and, for a shard, hand out the next range. A run that spawned a
/// child set it waits for stays `Running`; a child run reports to its set.
async fn finish_succeeded(
    store: &Arc<dyn SchedulerStore>,
    mut run: chronon_core::models::Run,
    job: &chronon_core::models::Job,
    logs: chronon_telemetry::CapturedLogs,
    duration_ms: i64,
    spawned: bool,
) {
    run.duration_ms = Some(duration_ms);
    if logs.stdout_text.is_some() {
        run.stdout_text = logs.stdout_text;
    }
    if logs.stderr_text.is_some() {
        run.stderr_text = logs.stderr_text;
    }
    if !is_shard_run(&run, job) {
        crate::children::complete_run(store, run, spawned).await;
        return;
    }
    run.complete();
    run.duration_ms = Some(duration_ms);
    warn_update_run(store, &run, "failed to persist successful worker run").await;
    sharding::on_shard_done(store, &run, job).await;
}

/// Save a failed run and queue its retry. For a shard with no retry left, apply the job's
/// `on_shard_failure` (pausing the set before the failure is saved, so no range slips out).
async fn finish_failed(
    store: &Arc<dyn SchedulerStore>,
    run: chronon_core::models::Run,
    job: &chronon_core::models::Job,
    status: RunStatus,
    err: String,
    logs: chronon_telemetry::CapturedLogs,
) {
    let shard = is_shard_run(&run, job);
    if shard && !job.retry_policy().should_retry(run.attempt) {
        sharding::before_final_failure(store, &run, job).await;
    }
    let mut ended = run.clone();
    ended.status = status;
    let retried = finalize_failed_run(store, run, job, status, err, Some(logs)).await;
    if shard && !retried {
        sharding::on_shard_done(store, &ended, job).await;
    }
}

/// First wait after a claim finds nothing; a claim that finds a run resets to it.
const IDLE_BACKOFF_MIN: Duration = Duration::from_millis(50);
/// Longest wait between claims on an idle pool, so new work starts within about a second.
const IDLE_BACKOFF_MAX: Duration = Duration::from_secs(1);

/// Double the idle wait, up to [`IDLE_BACKOFF_MAX`].
fn next_idle_backoff(current: Duration) -> Duration {
    current.saturating_mul(2).min(IDLE_BACKOFF_MAX)
}

async fn worker_slot(
    store: Arc<dyn SchedulerStore>,
    executor: Arc<Executor>,
    telemetry: Arc<dyn TelemetrySink>,
    cursor_sources: Arc<CursorSources>,
    pool: String,
    worker_id: String,
) {
    let mut idle_backoff = IDLE_BACKOFF_MIN;
    loop {
        if env_flag("CHRONON_DISABLE_WORKER") || env_flag("CHRONON_INTERACTIVE") {
            sleep(Duration::from_secs(30)).await;
            continue;
        }

        let now = Utc::now();
        let ttl = run_worker_lease_ttl_secs();
        let Some(mut run) = store
            .claim_next_queued(&pool, &worker_id, now, ttl)
            .await
            .ok()
            .flatten()
        else {
            sleep(idle_backoff).await;
            idle_backoff = next_idle_backoff(idle_backoff);
            continue;
        };
        idle_backoff = IDLE_BACKOFF_MIN;

        let Some(job_id) = run.job_id.clone() else {
            run.fail("missing job_id");
            warn_update_run(&store, &run, "failed to persist missing job_id failure").await;
            continue;
        };
        let Some(job) = store.get_job(&job_id).await.ok().flatten() else {
            run.fail("job not found");
            warn_update_run(&store, &run, "failed to persist job-not-found failure").await;
            continue;
        };

        let run_span = tracing::info_span!(
            "worker_run",
            run_id = %run.run_id,
            worker_id = %worker_id,
            pool = %pool,
            job_name = %job.job_name,
            script_name = %run.script_name,
        );

        async {
            tracing::info!("claimed run");

            run.start();
            run.status = RunStatus::Running;
            if let Err(e) = store.update_run(&run).await {
                warn!(
                    run_id = %run.run_id,
                    error = %e,
                    "failed to persist Running status after claim; abandoning run"
                );
                return;
            }

            let Some(run_values) = prepare_script(&store, &cursor_sources, &mut run, &job).await
            else {
                return;
            };

            let run_id = run.run_id.clone();
            let renew_store = Arc::clone(&store);
            let wid = worker_id.clone();
            let renew_every = Duration::from_secs(run_worker_lease_renew_secs());
            let renew_handle = tokio::spawn(async move {
                loop {
                    sleep(renew_every).await;
                    let ok = renew_store
                        .renew_run_lease(&run_id, &wid, Utc::now(), run_worker_lease_ttl_secs())
                        .await
                        .unwrap_or(false);
                    if !ok {
                        break;
                    }
                }
            });
            let _renew_guard = AbortOnDrop::new(renew_handle);

            let started = Utc::now();
            let job_name = job.job_name.clone();
            let sink = OutputSink::new(
                Arc::clone(&store),
                Some(Arc::clone(&executor.context_factory)),
                &run,
                run_values.clone(),
            );

            let (status_result, logs) = match job.timeout_ms {
                Some(ms) if ms > 0 => {
                    let exec =
                        execute_script_catch_panic(&executor, &sink, &run, run_values, job_name);
                    match timeout(Duration::from_millis(ms as u64), exec).await {
                        Ok(outcome) => (
                            outcome
                                .result
                                .map_err(|e| (RunStatus::Failed, e.to_string())),
                            outcome.logs,
                        ),
                        Err(_) => (
                            Err((RunStatus::Timeout, format!("run exceeded timeout_ms={ms}"))),
                            chronon_telemetry::CapturedLogs::default(),
                        ),
                    }
                }
                _ => {
                    let outcome =
                        execute_script_catch_panic(&executor, &sink, &run, run_values, job_name)
                            .await;
                    (
                        outcome
                            .result
                            .map_err(|e| (RunStatus::Failed, e.to_string())),
                        outcome.logs,
                    )
                }
            };

            let duration_ms = (Utc::now() - started).num_milliseconds();
            match status_result {
                Ok(()) => {
                    telemetry.record_counter(
                        "chronon_runs_completed",
                        &[("job", job.job_name.as_str())],
                        1,
                    );
                    tracing::info!(duration_ms, "worker run completed");
                    finish_succeeded(&store, run, &job, logs, duration_ms, sink.spawned()).await;
                }
                Err((status, err)) => {
                    telemetry.record_counter(
                        "chronon_runs_failed",
                        &[("job", job.job_name.as_str())],
                        1,
                    );
                    tracing::warn!(duration_ms, error = %err, ?status, "worker run failed");
                    run.duration_ms = Some(duration_ms);
                    finish_failed(&store, run, &job, status, err, logs).await;
                }
            }
        }
        .instrument(run_span)
        .await;
        crate::claim::report_waiting(&store, &telemetry, &job).await;
    }
}

async fn heartbeat_worker(store: &Arc<dyn SchedulerStore>, worker_id: &str, pool: &str) {
    let now = Utc::now();
    let row_id = worker_row_id(worker_id);
    let worker = Worker {
        worker_id: row_id.clone(),
        pool_id: pool.to_string(),
        cell_id: None,
        status: WorkerStatus::Online,
        last_heartbeat_at: now,
        capacity_json: None,
        created_at: now,
        updated_at: now,
    };
    if store.register_worker(&worker).await.is_ok() {
        if let Err(e) = store.heartbeat_worker(&row_id, now).await {
            warn!(
                worker_id = %row_id,
                error = %e,
                "failed to heartbeat worker after register"
            );
        }
    }
}

/// Spawn worker slots + heartbeat until `shutdown` is notified.
///
/// Worker id is `{instance_id}:{pool_id}`; concurrency from `CHRONON_WORKER_CONCURRENCY`.
/// Respects `CHRONON_DISABLE_WORKER` by sleeping without claiming runs.
pub async fn run_worker_loop(
    store: Arc<dyn SchedulerStore>,
    executor: Arc<Executor>,
    telemetry: Arc<dyn TelemetrySink>,
    cursor_sources: Arc<CursorSources>,
    pool_id: String,
    instance_id: String,
    shutdown: Arc<Notify>,
) {
    let worker_id = format!("{instance_id}:{pool_id}");
    let n = worker_concurrency_from_env();

    for i in 0..n {
        let store = Arc::clone(&store);
        let executor = Arc::clone(&executor);
        let telemetry = Arc::clone(&telemetry);
        let cursor_sources = Arc::clone(&cursor_sources);
        let pool = pool_id.clone();
        let wid = format!("{worker_id}:{i}");
        tokio::spawn(async move {
            worker_slot(store, executor, telemetry, cursor_sources, pool, wid).await;
        });
    }

    {
        let store = Arc::clone(&store);
        let shutdown = Arc::clone(&shutdown);
        tokio::spawn(async move {
            run_reclaim_loop(store, shutdown).await;
        });
    }

    let mut interval = tokio::time::interval(Duration::from_secs(5));
    loop {
        tokio::select! {
            () = shutdown.notified() => break,
            _ = interval.tick() => {
                heartbeat_worker(&store, &worker_id, &pool_id).await;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn idle_backoff_doubles_from_50ms_to_a_1s_cap() {
        let mut wait = IDLE_BACKOFF_MIN;
        let mut seen = vec![wait.as_millis()];
        for _ in 0..7 {
            wait = next_idle_backoff(wait);
            seen.push(wait.as_millis());
        }
        assert_eq!(seen, [50, 100, 200, 400, 800, 1000, 1000, 1000]);
    }
}
