//! Background deletion of finished runs older than the retention window.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use chronon_core::store::SchedulerStore;
use tokio::sync::Notify;
use tokio::time::sleep;
use tracing::{info, warn};

/// Env var naming the retention window in days. `0` turns the sweep off.
pub const RUN_RETENTION_DAYS_ENV: &str = "CHRONON_RUN_RETENTION_DAYS";

/// Days of finished-run history kept when nothing else is configured.
pub const DEFAULT_RUN_RETENTION_DAYS: u32 = 30;

const DEFAULT_SWEEP_INTERVAL: Duration = Duration::from_secs(10 * 60);
const DEFAULT_SWEEP_BATCH: usize = 5_000;

/// How long finished runs are kept, and how the sweep that deletes older ones paces itself.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct RunRetention {
    /// Finished runs older than this are deleted. `None` turns the sweep off.
    pub(crate) window: Option<chrono::Duration>,
    /// Time between sweeps.
    pub(crate) interval: Duration,
    /// Runs deleted per store call. A sweep keeps calling while a call fills its batch.
    pub(crate) batch: usize,
}

impl RunRetention {
    /// Keep `days` of history; `0` turns the sweep off.
    pub(crate) fn days(days: u32) -> Self {
        Self {
            window: (days > 0).then(|| chrono::Duration::days(i64::from(days))),
            interval: DEFAULT_SWEEP_INTERVAL,
            batch: DEFAULT_SWEEP_BATCH,
        }
    }

    /// Read [`RUN_RETENTION_DAYS_ENV`]; see [`parse_retention_days`].
    pub(crate) fn from_env() -> Self {
        Self::days(parse_retention_days(
            std::env::var(RUN_RETENTION_DAYS_ENV).ok().as_deref(),
        ))
    }
}

/// Parse a [`RUN_RETENTION_DAYS_ENV`] value. Unset means [`DEFAULT_RUN_RETENTION_DAYS`]; a value
/// that isn't a whole number of days logs a warning and also falls back to the default.
pub(crate) fn parse_retention_days(raw: Option<&str>) -> u32 {
    let Some(raw) = raw else {
        return DEFAULT_RUN_RETENTION_DAYS;
    };
    raw.trim().parse().unwrap_or_else(|_| {
        warn!(
            value = raw,
            default = DEFAULT_RUN_RETENTION_DAYS,
            "{RUN_RETENTION_DAYS_ENV} is not a whole number of days; using the default"
        );
        DEFAULT_RUN_RETENTION_DAYS
    })
}

/// Delete finished runs older than `retention.window` every `retention.interval` until
/// `shutdown` is notified.
///
/// Returns at once when retention is off. A sweep runs only while `is_leader` is set, so one
/// node of a coordinator group deletes and the others wait. It runs as the store itself: no
/// actor is involved.
pub(crate) async fn run_retention_loop(
    store: Arc<dyn SchedulerStore>,
    retention: RunRetention,
    is_leader: Arc<AtomicBool>,
    shutdown: Arc<Notify>,
) {
    let Some(window) = retention.window else {
        return;
    };
    loop {
        tokio::select! {
            () = shutdown.notified() => break,
            () = sleep(retention.interval) => {
                if is_leader.load(Ordering::Acquire) {
                    sweep_once(store.as_ref(), window, retention.batch).await;
                }
            }
        }
    }
}

/// Delete batches until one comes back short of `batch`, then log the total.
async fn sweep_once(store: &dyn SchedulerStore, window: chrono::Duration, batch: usize) {
    let cutoff = chrono::Utc::now() - window;
    let mut total: u64 = 0;
    loop {
        match store.delete_finished_runs_before(cutoff, batch).await {
            Ok(deleted) => {
                total = total.saturating_add(deleted);
                if usize::try_from(deleted).map_or(true, |d| d < batch) {
                    break;
                }
            }
            Err(e) => {
                warn!(error = %e, "failed to delete finished chronon runs");
                break;
            }
        }
    }
    if total > 0 {
        info!(count = total, %cutoff, "deleted finished chronon runs past retention");
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::Utc;
    use chronon_backend_mem::InMemorySchedulerStore;
    use chronon_core::models::{Run, RunStatus};

    #[test]
    fn parse_retention_days_reads_zero_number_and_default() {
        assert_eq!(parse_retention_days(None), DEFAULT_RUN_RETENTION_DAYS);
        assert_eq!(parse_retention_days(Some("0")), 0);
        assert_eq!(parse_retention_days(Some(" 7 ")), 7);
        assert_eq!(
            parse_retention_days(Some("thirty")),
            DEFAULT_RUN_RETENTION_DAYS
        );
        assert_eq!(parse_retention_days(Some("-1")), DEFAULT_RUN_RETENTION_DAYS);
    }

    #[test]
    fn zero_days_turns_retention_off() {
        assert_eq!(RunRetention::days(0).window, None);
        assert_eq!(
            RunRetention::days(30).window,
            Some(chrono::Duration::days(30))
        );
    }

    async fn store_with_old_finished_run() -> (Arc<dyn SchedulerStore>, String) {
        let store: Arc<dyn SchedulerStore> = Arc::new(InMemorySchedulerStore::new());
        let mut run = Run::new("noop", Utc::now() - chrono::Duration::days(90));
        run.status = RunStatus::Success;
        run.finished_at = Some(run.scheduled_for);
        store.create_run(&run).await.unwrap();
        (store, run.run_id)
    }

    fn fast(days: u32) -> RunRetention {
        RunRetention {
            interval: Duration::from_millis(5),
            batch: 1,
            ..RunRetention::days(days)
        }
    }

    #[tokio::test]
    async fn retention_off_returns_and_keeps_runs() {
        let (store, run_id) = store_with_old_finished_run().await;
        let shutdown = Arc::new(Notify::new());
        tokio::time::timeout(
            Duration::from_secs(1),
            run_retention_loop(
                Arc::clone(&store),
                fast(0),
                Arc::new(AtomicBool::new(true)),
                shutdown,
            ),
        )
        .await
        .expect("loop returns at once when retention is off");
        assert!(store.get_run(&run_id).await.unwrap().is_some());
    }

    #[tokio::test]
    async fn retention_off_from_env_value_zero() {
        assert_eq!(
            RunRetention::days(parse_retention_days(Some("0"))).window,
            None
        );
    }

    #[tokio::test]
    async fn leader_sweep_deletes_old_finished_runs() {
        let (store, run_id) = store_with_old_finished_run().await;
        let mut second = Run::new("noop", Utc::now() - chrono::Duration::days(60));
        second.status = RunStatus::Failed;
        store.create_run(&second).await.unwrap();
        let shutdown = Arc::new(Notify::new());
        let task = tokio::spawn(run_retention_loop(
            Arc::clone(&store),
            fast(30),
            Arc::new(AtomicBool::new(true)),
            Arc::clone(&shutdown),
        ));
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        while store.get_run(&run_id).await.unwrap().is_some()
            || store.get_run(&second.run_id).await.unwrap().is_some()
        {
            assert!(
                tokio::time::Instant::now() < deadline,
                "sweep never deleted both runs"
            );
            sleep(Duration::from_millis(5)).await;
        }
        task.abort();
    }

    #[tokio::test]
    async fn one_sweep_loops_until_a_short_batch() {
        let (store, first) = store_with_old_finished_run().await;
        let mut second = Run::new("noop", Utc::now() - chrono::Duration::days(60));
        second.status = RunStatus::Canceled;
        store.create_run(&second).await.unwrap();
        let mut recent = Run::new("noop", Utc::now());
        recent.status = RunStatus::Success;
        recent.finished_at = Some(recent.scheduled_for);
        store.create_run(&recent).await.unwrap();

        sweep_once(store.as_ref(), chrono::Duration::days(30), 1).await;

        assert!(store.get_run(&first).await.unwrap().is_none());
        assert!(store.get_run(&second.run_id).await.unwrap().is_none());
        assert!(store.get_run(&recent.run_id).await.unwrap().is_some());
    }

    #[tokio::test]
    async fn non_leader_sweep_deletes_nothing() {
        let (store, run_id) = store_with_old_finished_run().await;
        let shutdown = Arc::new(Notify::new());
        let task = tokio::spawn(run_retention_loop(
            Arc::clone(&store),
            fast(30),
            Arc::new(AtomicBool::new(false)),
            Arc::clone(&shutdown),
        ));
        sleep(Duration::from_millis(100)).await;
        assert!(store.get_run(&run_id).await.unwrap().is_some());
        task.abort();
    }
}
