//! Coordinator tick: claim due jobs and enqueue runs.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use chrono::{DateTime, Utc};
use chronon_core::models::{Job, MisfirePolicy, OnBusy, Run, RunStatus, ScheduleKind};
use chronon_core::store::SchedulerStore;
use chronon_core::{fill_new_run, Result, RunTrigger};
use chronon_telemetry::TelemetrySink;
use tokio::sync::Notify;
use tokio::time::sleep;
use tracing::warn;

use crate::cron::CronExpr;
use crate::env::env_flag;
use crate::partition_assigner::PartitionAssigner;
use crate::partitioning::{self, job_execution_pool_id};

/// Longest an idle tick sleeps. Jobs added or changed while the loop sleeps (from this process,
/// the HTTP API, a remote client or a direct store write) are picked up on the next tick, so this
/// bounds how late a new job can fire.
const MAX_IDLE_SLEEP: Duration = Duration::from_secs(1);

/// Queued runs of `job_id`, counting at most `cap`.
async fn queued_runs(store: &Arc<dyn SchedulerStore>, job_id: &str, cap: usize) -> Result<i64> {
    let queued = store
        .list_runs_after(Some(job_id), Some(RunStatus::Queued), None, cap)
        .await?;
    Ok(queued.len() as i64)
}

/// Whether a due job's tick is held back by [`Job::on_busy`]. The claim check is what limits
/// how many runs go at once; this only decides whether the tick adds a run to the queue.
///
/// - [`OnBusy::Skip`]: hold when queued, claimed and running runs already fill
///   [`Job::concurrency`] (the tick loop's behaviour before `on_busy` existed). Records
///   `chronon.tick.skipped_busy`.
/// - [`OnBusy::QueueOne`]: hold while a run of the job is already queued.
/// - [`OnBusy::Queue`]: never hold.
async fn held_by_on_busy(
    store: &Arc<dyn SchedulerStore>,
    telemetry: &Arc<dyn TelemetrySink>,
    job: &Job,
) -> Result<bool> {
    match job.on_busy {
        OnBusy::Queue => Ok(false),
        OnBusy::QueueOne => Ok(queued_runs(store, &job.job_id, 1).await? > 0),
        OnBusy::Skip => {
            let limit = i64::from(job.concurrency);
            let cap = usize::try_from(job.concurrency.max(1)).unwrap_or(1);
            let active = store.count_active_runs_for_job(&job.job_id).await?
                + queued_runs(store, &job.job_id, cap).await?;
            if active < limit {
                return Ok(false);
            }
            tracing::info!(
                event = "chronon.tick.skipped_busy",
                job_id = %job.job_id,
                active,
                limit,
                "tick skipped: every slot of the job is busy"
            );
            telemetry.log_event(
                "chronon.tick.skipped_busy",
                &[
                    ("job_id", &job.job_id),
                    ("active", &active.to_string()),
                    ("limit", &limit.to_string()),
                ],
            );
            Ok(true)
        }
    }
}

fn cron_next_run_at(job: &Job, after: DateTime<Utc>) -> Option<DateTime<Utc>> {
    job.cron_expr
        .as_ref()
        .and_then(|expr| CronExpr::parse(expr, job.timezone.as_deref()).ok())
        .and_then(|c| c.next_after(after))
}

/// `max_misfire_window_secs == 0` disables gating (always enqueue). Otherwise enqueue only when
/// lateness is within the window and `run_immediately` is true.
fn should_enqueue_for_misfire(
    scheduled_for: DateTime<Utc>,
    now: DateTime<Utc>,
    policy: &MisfirePolicy,
) -> bool {
    if policy.max_misfire_window_secs == 0 {
        return true;
    }
    let lateness_secs = now
        .signed_duration_since(scheduled_for)
        .num_seconds()
        .max(0) as u64;
    if lateness_secs == 0 {
        return true;
    }
    lateness_secs <= policy.max_misfire_window_secs && policy.run_immediately
}

async fn skip_due_job(
    store: &Arc<dyn SchedulerStore>,
    telemetry: &Arc<dyn TelemetrySink>,
    job: &Job,
    job_id: &str,
    now: DateTime<Utc>,
) -> Result<bool> {
    if job.schedule_kind == ScheduleKind::RunOnce {
        if let Err(e) = store.mark_run_once_completed(job_id, now).await {
            warn!(
                job_id = %job_id,
                error = %e,
                "failed to mark run-once completed during skip"
            );
        }
    }
    let next_run_at = if job.schedule_kind == ScheduleKind::Cron {
        cron_next_run_at(job, now)
    } else {
        None
    };
    if let Err(e) = store.persist_post_tick_job_state(job_id, next_run_at).await {
        telemetry.log_event(
            "chronon_scheduler_error",
            &[("component", "tick_loop"), ("message", &e.to_string())],
        );
    }
    if let Err(e) = store.release_job_tick_claim(job_id).await {
        warn!(
            job_id = %job_id,
            error = %e,
            "failed to release job tick claim during skip"
        );
    }
    Ok(false)
}

/// The run a tick enqueues for `job`: run values filled and params resolved.
///
/// A params template that doesn't resolve (say, saved before templates were checked) gives a
/// failed run that says why, instead of a run with half-filled params.
fn new_tick_run(job: &Job, scheduled_for: DateTime<Utc>) -> Run {
    let mut run = Run::for_job(&job.job_id, &job.script_name, scheduled_for);
    run.actor_json = job.actor_json.clone();
    run.pool_id = Some(job_execution_pool_id(job));
    let trigger = if job.schedule_kind == ScheduleKind::RunOnce {
        RunTrigger::RunOnce
    } else {
        RunTrigger::Cron
    };
    if let Err(e) = fill_new_run(&mut run, job, trigger, &job.params_json) {
        warn!(
            job_id = %job.job_id,
            run_id = %run.run_id,
            error = %e,
            "job params template did not resolve; creating the run as failed"
        );
        run.params_json = job.params_json.clone();
        run.fail(e.to_string());
    }
    run
}

async fn enqueue_due_job(
    store: &Arc<dyn SchedulerStore>,
    telemetry: &Arc<dyn TelemetrySink>,
    instance_id: &str,
    job_id: &str,
) -> Result<bool> {
    let now = Utc::now();
    let claim_id = format!("{instance_id}:{}", uuid::Uuid::new_v4());
    let lease_ttl = partitioning::job_claim_lease_ttl_secs();

    let Ok(true) = store
        .claim_job_for_tick(job_id, &claim_id, now, lease_ttl)
        .await
    else {
        return Ok(false);
    };

    let Some(job) = store.get_job(job_id).await? else {
        if let Err(e) = store.release_job_tick_claim(job_id).await {
            warn!(
                job_id = %job_id,
                error = %e,
                "failed to release job tick claim after missing job"
            );
        }
        return Ok(false);
    };

    let held = match held_by_on_busy(store, telemetry, &job).await {
        Ok(held) => held,
        Err(e) => {
            // Enqueue anyway: the claim check still keeps the job within its limit.
            warn!(
                job_id = %job_id,
                error = %e,
                "failed to read run counts for on_busy; enqueuing"
            );
            false
        }
    };
    if held {
        if let Err(e) = store.release_job_tick_claim(job_id).await {
            warn!(
                job_id = %job_id,
                error = %e,
                "failed to release job tick claim while the job is busy"
            );
        }
        return Ok(false);
    }

    let scheduled_for = job.next_run_at.unwrap_or(now);
    if !should_enqueue_for_misfire(scheduled_for, now, &job.misfire_policy()) {
        return skip_due_job(store, telemetry, &job, job_id, now).await;
    }

    if job.schedule_kind == ScheduleKind::RunOnce {
        match store
            .try_claim_run_once(job_id, instance_id, now, lease_ttl)
            .await
        {
            Ok(true) => {}
            Ok(false) => {
                if let Err(e) = store.release_job_tick_claim(job_id).await {
                    warn!(
                        job_id = %job_id,
                        error = %e,
                        "failed to release job tick claim after run-once contention"
                    );
                }
                return Ok(false);
            }
            Err(e) => {
                telemetry.log_event(
                    "chronon_scheduler_error",
                    &[("component", "tick_loop"), ("message", &e.to_string())],
                );
                if let Err(release_err) = store.release_job_tick_claim(job_id).await {
                    warn!(
                        job_id = %job_id,
                        error = %release_err,
                        "failed to release job tick claim after run-once claim error"
                    );
                }
                return Ok(false);
            }
        }
    }

    let run = new_tick_run(&job, scheduled_for);

    let run_id = run.run_id.clone();
    if let Err(e) = store.create_run(&run).await {
        warn!(
            job_id = %job_id,
            run_id = %run_id,
            error = %e,
            "failed to create run during tick enqueue"
        );
        if job.schedule_kind == ScheduleKind::RunOnce {
            if let Err(release_err) = store
                .release_run_once_claim(job_id, instance_id, Utc::now())
                .await
            {
                warn!(
                    job_id = %job_id,
                    error = %release_err,
                    "failed to release run-once claim after create_run failure"
                );
            }
        }
        if let Err(release_err) = store.release_job_tick_claim(job_id).await {
            warn!(
                job_id = %job_id,
                error = %release_err,
                "failed to release job tick claim after create_run failure"
            );
        }
        return Ok(false);
    }

    if job.schedule_kind == ScheduleKind::RunOnce {
        if let Err(e) = store.mark_run_once_completed(job_id, Utc::now()).await {
            warn!(
                job_id = %job_id,
                error = %e,
                "failed to mark run-once completed after enqueue"
            );
        }
    }

    telemetry.log_event(
        "chronon_scheduler_info",
        &[
            ("component", "tick_loop"),
            (
                "message",
                &format!(
                    "enqueued run run_id={run_id} job_id={} job_name={} script={}",
                    job.job_id, job.job_name, job.script_name
                ),
            ),
        ],
    );

    let next_run_at = if job.schedule_kind == ScheduleKind::Cron {
        cron_next_run_at(&job, now)
    } else {
        None
    };

    if let Err(e) = store.persist_post_tick_job_state(job_id, next_run_at).await {
        telemetry.log_event(
            "chronon_scheduler_error",
            &[("component", "tick_loop"), ("message", &e.to_string())],
        );
    }

    Ok(true)
}

#[cfg(test)]
mod misfire_tests {
    use super::*;
    use chronon_core::models::MisfirePolicy;

    #[test]
    fn window_zero_always_enqueues() {
        let now = Utc::now();
        let past = now - chrono::Duration::hours(2);
        let policy = MisfirePolicy::default();
        assert!(should_enqueue_for_misfire(past, now, &policy));
    }

    #[test]
    fn within_window_requires_run_immediately() {
        let now = Utc::now();
        let past = now - chrono::Duration::seconds(30);
        let skip = MisfirePolicy {
            run_immediately: false,
            max_misfire_window_secs: 60,
        };
        let fire = MisfirePolicy {
            run_immediately: true,
            max_misfire_window_secs: 60,
        };
        assert!(!should_enqueue_for_misfire(past, now, &skip));
        assert!(should_enqueue_for_misfire(past, now, &fire));
    }

    #[test]
    fn outside_window_skips() {
        let now = Utc::now();
        let past = now - chrono::Duration::seconds(120);
        let policy = MisfirePolicy {
            run_immediately: true,
            max_misfire_window_secs: 60,
        };
        assert!(!should_enqueue_for_misfire(past, now, &policy));
    }
}

#[cfg(test)]
mod on_busy_tests {
    use super::*;
    use chronon_backend_mem::InMemorySchedulerStore;
    use chronon_telemetry::RecordingSink;

    struct Fixture {
        store: Arc<dyn SchedulerStore>,
        sink: RecordingSink,
        telemetry: Arc<dyn TelemetrySink>,
        job: Job,
    }

    /// A due cron job with `concurrency` 1, `on_busy`, and runs in `statuses`.
    async fn fixture(on_busy: OnBusy, statuses: &[RunStatus]) -> Fixture {
        let store: Arc<dyn SchedulerStore> = Arc::new(InMemorySchedulerStore::new());
        let mut job = Job::new("busy-job", "test_script");
        job.schedule_kind = ScheduleKind::Cron;
        job.cron_expr = Some("* * * * *".to_string());
        job.next_run_at = Some(Utc::now());
        job.on_busy = on_busy;
        store.upsert_job(&job).await.unwrap();
        for status in statuses {
            let mut run = Run::for_job(&job.job_id, &job.script_name, Utc::now());
            run.status = *status;
            store.create_run(&run).await.unwrap();
        }
        let sink = RecordingSink::new();
        let telemetry: Arc<dyn TelemetrySink> = Arc::new(sink.clone());
        Fixture {
            store,
            sink,
            telemetry,
            job,
        }
    }

    impl Fixture {
        async fn tick(&self) -> bool {
            enqueue_due_job(&self.store, &self.telemetry, "test", &self.job.job_id)
                .await
                .unwrap()
        }

        async fn runs(&self, status: RunStatus) -> usize {
            self.store
                .list_runs_for_job(&self.job.job_id, 100)
                .await
                .unwrap()
                .iter()
                .filter(|r| r.status == status)
                .count()
        }

        fn skipped_busy_events(&self) -> usize {
            self.sink
                .events()
                .iter()
                .filter(|e| e.schema == "chronon.tick.skipped_busy")
                .count()
        }
    }

    #[tokio::test]
    async fn skip_skips_tick_when_full_and_records_it() {
        let f = fixture(OnBusy::Skip, &[RunStatus::Running]).await;
        assert!(!f.tick().await);
        assert_eq!(f.runs(RunStatus::Queued).await, 0);
        assert_eq!(f.skipped_busy_events(), 1);
        let event = &f.sink.events()[0];
        assert_eq!(event.fields["active"], "1");
        assert_eq!(event.fields["limit"], "1");
        // The tick claim is released, so the next tick looks again.
        assert!(f
            .store
            .get_job(&f.job.job_id)
            .await
            .unwrap()
            .unwrap()
            .claim_lease_until
            .is_none());
    }

    #[tokio::test]
    async fn skip_counts_a_queued_run_against_the_limit() {
        let f = fixture(OnBusy::Skip, &[RunStatus::Queued]).await;
        assert!(!f.tick().await);
        assert_eq!(f.runs(RunStatus::Queued).await, 1);
        assert_eq!(f.skipped_busy_events(), 1);
    }

    #[tokio::test]
    async fn skip_enqueues_when_a_slot_is_free() {
        let f = fixture(OnBusy::Skip, &[RunStatus::Success]).await;
        assert!(f.tick().await);
        assert_eq!(f.runs(RunStatus::Queued).await, 1);
        assert_eq!(f.skipped_busy_events(), 0);
    }

    #[tokio::test]
    async fn queue_one_queues_one_run_then_holds() {
        let f = fixture(OnBusy::QueueOne, &[RunStatus::Running]).await;
        assert!(f.tick().await, "full job: one run waits");
        assert_eq!(f.runs(RunStatus::Queued).await, 1);
        assert!(!f.tick().await, "a run is already waiting");
        assert_eq!(f.runs(RunStatus::Queued).await, 1);
        assert_eq!(f.skipped_busy_events(), 0);
    }

    #[tokio::test]
    async fn queue_always_enqueues() {
        let f = fixture(OnBusy::Queue, &[RunStatus::Running, RunStatus::Queued]).await;
        assert!(f.tick().await);
        assert!(f.tick().await);
        assert_eq!(f.runs(RunStatus::Queued).await, 3);
        assert_eq!(f.skipped_busy_events(), 0);
    }
}

#[cfg(test)]
mod idle_sleep_tests {
    use super::*;
    use crate::{Scheduler, SchedulerConfig};
    use chronon_backend_mem::InMemorySchedulerStore;
    use chronon_telemetry::NoOpSink;

    fn cron_job(name: &str, next_run_at: DateTime<Utc>) -> Job {
        let mut job = Job::new(name, "test_script");
        job.schedule_kind = ScheduleKind::Cron;
        job.cron_expr = Some("* * * * *".to_string());
        job.next_run_at = Some(next_run_at);
        job.partition_hash = Some(0);
        job.enabled = true;
        job
    }

    async fn embedded_scheduler(store: Arc<dyn SchedulerStore>) -> Scheduler {
        let scheduler = Scheduler::new(
            SchedulerConfig {
                embedded: true,
                num_partitions: 1,
                ..Default::default()
            },
            store,
            Arc::new(NoOpSink),
        );
        scheduler.init_partitions().await;
        scheduler
    }

    #[tokio::test]
    async fn idle_tick_sleeps_at_most_max_idle() {
        let store: Arc<dyn SchedulerStore> = Arc::new(InMemorySchedulerStore::new());
        let far = cron_job("far-job", Utc::now() + chrono::Duration::hours(1));
        store.upsert_job(&far).await.unwrap();
        let scheduler = embedded_scheduler(Arc::clone(&store)).await;

        let result = tokio::time::timeout(Duration::from_secs(2), scheduler.tick_once())
            .await
            .expect("idle tick should wake within MAX_IDLE_SLEEP")
            .unwrap();
        assert_eq!(result.due_count, 0);
    }

    #[tokio::test]
    async fn tick_stores_run_values_and_resolved_params() {
        let store: Arc<dyn SchedulerStore> = Arc::new(InMemorySchedulerStore::new());
        let mut job = cron_job("tagged-job", Utc::now());
        job.params_json = serde_json::json!({"tag": "{job.name}-{run.attempt}", "n": 1});
        store.upsert_job(&job).await.unwrap();
        let scheduler = embedded_scheduler(Arc::clone(&store)).await;

        let result = scheduler.tick_once().await.unwrap();
        assert_eq!(result.enqueued, 1);
        let runs = store.list_runs_for_job(&job.job_id, 10).await.unwrap();
        assert_eq!(runs.len(), 1);
        assert_eq!(
            runs[0].params_json,
            serde_json::json!({"tag": "tagged-job-1", "n": 1})
        );
        let values = chronon_core::RunValues::for_run(&runs[0], &job).unwrap();
        assert_eq!(values.run.id, runs[0].run_id);
        assert_eq!(values.run.trigger, RunTrigger::Cron);
        assert_eq!(values.job.name, "tagged-job");
    }

    #[tokio::test]
    async fn tick_fails_run_whose_template_does_not_resolve() {
        let store: Arc<dyn SchedulerStore> = Arc::new(InMemorySchedulerStore::new());
        let mut job = cron_job("stale-template", Utc::now());
        // Saved straight to the store, so never checked: no child values on a cron run.
        job.params_json = serde_json::json!({"i": "{child.index}"});
        store.upsert_job(&job).await.unwrap();
        let scheduler = embedded_scheduler(Arc::clone(&store)).await;

        scheduler.tick_once().await.unwrap();
        let runs = store.list_runs_for_job(&job.job_id, 10).await.unwrap();
        assert_eq!(runs.len(), 1);
        assert_eq!(runs[0].status, chronon_core::RunStatus::Failed);
        let message = runs[0].error_json.as_ref().unwrap()["message"]
            .as_str()
            .unwrap()
            .to_string();
        assert!(message.contains("child.index"), "{message}");
    }

    #[tokio::test]
    async fn loop_picks_up_job_added_while_idle() {
        let store: Arc<dyn SchedulerStore> = Arc::new(InMemorySchedulerStore::new());
        let far = cron_job("far-job", Utc::now() + chrono::Duration::hours(1));
        store.upsert_job(&far).await.unwrap();
        let scheduler = embedded_scheduler(Arc::clone(&store)).await;

        let shutdown = Arc::new(Notify::new());
        let loop_task = tokio::spawn(run_coordinator_tick_loop(
            Arc::clone(&store),
            scheduler.telemetry(),
            scheduler.instance_id().to_string(),
            scheduler.assigner(),
            Arc::new(AtomicBool::new(true)),
            Arc::clone(&shutdown),
        ));
        sleep(Duration::from_millis(100)).await;

        let due = cron_job("due-job", Utc::now());
        store.upsert_job(&due).await.unwrap();

        let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
        loop {
            let runs = store.list_runs_for_job(&due.job_id, 10).await.unwrap();
            if !runs.is_empty() {
                break;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "job added while idle was not enqueued within 3 s"
            );
            sleep(Duration::from_millis(50)).await;
        }

        shutdown.notify_waiters();
        loop_task.abort();
    }
}

/// Result of one coordinator tick.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TickResult {
    /// Runs successfully enqueued during this tick.
    pub enqueued: usize,
    /// Due jobs discovered before claim filtering.
    pub due_count: usize,
}

/// Executes one coordinator tick: query due jobs, claim, enqueue runs, sleep.
///
/// Honors `CHRONON_DISABLE_COORDINATOR` and drains quickly when the due batch is large.
/// Updates `draining` to request shorter sleeps on subsequent ticks when backlogged.
/// With nothing due, sleeps until the next known fire time but never more than one second,
/// so jobs added or changed from any process are seen within about a second.
#[tracing::instrument(
    skip(store, telemetry, assigner, draining),
    fields(instance_id = %instance_id)
)]
pub async fn run_one_tick(
    store: &Arc<dyn SchedulerStore>,
    telemetry: &Arc<dyn TelemetrySink>,
    instance_id: &str,
    assigner: &PartitionAssigner,
    draining: &mut bool,
) -> TickResult {
    if env_flag("CHRONON_DISABLE_COORDINATOR") || env_flag("CHRONON_INTERACTIVE") {
        sleep(Duration::from_secs(30)).await;
        return TickResult {
            enqueued: 0,
            due_count: 0,
        };
    }

    let tick_ms = partitioning::tick_interval_ms_from_env();
    let batch_limit = partitioning::tick_batch_limit_from_env();

    telemetry.record_counter("chronon_scheduler_ticks", &[("component", "scheduler")], 1);
    tracing::debug!(tick_ms, batch_limit, "scheduler tick started");

    let owned = assigner.owned_partitions().await;
    if owned.is_empty() {
        sleep(Duration::from_millis(500)).await;
        return TickResult {
            enqueued: 0,
            due_count: 0,
        };
    }

    let now = Utc::now();
    let lookahead_ms: i64 = if *draining { 50 } else { 0 };
    let due_until = now + chrono::Duration::milliseconds(lookahead_ms);

    let ids = match store
        .find_due_job_ids_in_partitions(&owned, due_until, batch_limit)
        .await
    {
        Ok(ids) => ids,
        Err(e) => {
            telemetry.log_event(
                "chronon_scheduler_warn",
                &[("component", "tick_loop"), ("message", &e.to_string())],
            );
            sleep(Duration::from_millis(tick_ms)).await;
            return TickResult {
                enqueued: 0,
                due_count: 0,
            };
        }
    };

    if ids.is_empty() {
        *draining = false;
        let wait = match store.min_next_run_at_in_partitions(&owned).await {
            Ok(Some(t)) => {
                let buf_ms = 20i64;
                let ms = t
                    .signed_duration_since(now)
                    .num_milliseconds()
                    .saturating_sub(buf_ms)
                    .max(0);
                Duration::from_millis(ms as u64).min(MAX_IDLE_SLEEP)
            }
            _ => Duration::from_millis(tick_ms),
        };
        sleep(wait).await;
        return TickResult {
            enqueued: 0,
            due_count: 0,
        };
    }

    let min_next = store
        .min_next_run_at_in_partitions(&owned)
        .await
        .ok()
        .flatten();
    let soon = min_next.is_some_and(|t| t <= now + chrono::Duration::milliseconds(250));
    *draining = u32::try_from(ids.len()).unwrap_or(u32::MAX) >= batch_limit / 2 || soon;

    let due_count = ids.len();
    let mut enqueued = 0usize;
    for job_id in ids {
        if enqueue_due_job(store, telemetry, instance_id, &job_id)
            .await
            .is_ok_and(|v| v)
        {
            enqueued += 1;
        }
    }

    if *draining {
        tokio::task::yield_now().await;
    } else {
        sleep(Duration::from_millis(tick_ms)).await;
    }

    tracing::debug!(
        enqueued,
        due_count,
        draining = *draining,
        "scheduler tick finished"
    );
    TickResult {
        enqueued,
        due_count,
    }
}

/// Coordinator-only loop (never executes scripts).
///
/// Runs [`run_one_tick`] until `shutdown` is notified; used by distributed coordinator
/// processes separate from worker executors. While `is_leader` is false, sleeps and
/// rechecks instead of ticking — only the elected leader should scan for due jobs in
/// split deployments (see [`crate::leader::LeaderElector`]). Embedded hosts pass a
/// permanently-`true` flag, so their loop body is unaffected.
pub async fn run_coordinator_tick_loop(
    store: Arc<dyn SchedulerStore>,
    telemetry: Arc<dyn TelemetrySink>,
    instance_id: String,
    assigner: Arc<PartitionAssigner>,
    is_leader: Arc<AtomicBool>,
    shutdown: Arc<Notify>,
) {
    let mut draining = false;
    loop {
        if !is_leader.load(Ordering::SeqCst) {
            let standby_wait = Duration::from_millis(partitioning::tick_interval_ms_from_env());
            tokio::select! {
                () = shutdown.notified() => break,
                () = sleep(standby_wait) => {}
            }
            continue;
        }
        tokio::select! {
            () = shutdown.notified() => break,
            _ = run_one_tick(&store, &telemetry, &instance_id, &assigner, &mut draining) => {}
        }
    }
}
