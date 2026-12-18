//! Runs at once: the slot check for Run now, and the waiting-for-a-slot gauge.
//!
//! The limit itself is enforced by the store when a worker claims a run
//! ([`SchedulerStore::claim_next_queued`]): a queued run of a job whose Claimed + Running
//! count has reached [`Job::concurrency`] stays `Queued` until a slot frees. This module only
//! reads the same counts to refuse Run now on a full [`OnBusy::Skip`] job and to report how
//! many runs are waiting.

use std::sync::Arc;

use chronon_core::models::{Job, OnBusy, RunStatus};
use chronon_core::store::SchedulerStore;
use chronon_core::{ChrononError, Result};
use chronon_telemetry::TelemetrySink;

/// Gauge of queued runs held back by their job's limit, labelled by `job_name`.
pub const RUNS_WAITING_FOR_SLOT: &str = "chronon_runs_waiting_for_slot";

/// Most queued runs read when computing [`RUNS_WAITING_FOR_SLOT`].
const WAITING_SCAN_CAP: usize = 1_000;

/// A job's slot use at one moment.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct SlotState {
    /// Claimed + Running runs of the job.
    pub(crate) active: i64,
    /// The job's [`Job::concurrency`].
    pub(crate) limit: i32,
}

impl SlotState {
    /// Read the job's current slot use from the store.
    pub(crate) async fn read(store: &Arc<dyn SchedulerStore>, job: &Job) -> Result<Self> {
        Ok(Self {
            active: store.count_active_runs_for_job(&job.job_id).await?,
            limit: job.concurrency,
        })
    }

    /// Every slot is taken.
    pub(crate) fn is_full(self) -> bool {
        self.active >= i64::from(self.limit)
    }

    /// Slots still free (zero when full).
    fn free(self) -> i64 {
        (i64::from(self.limit) - self.active).max(0)
    }
}

/// Check Run now against the job's limit.
///
/// # Errors
///
/// [`ChrononError::Busy`] when every slot is taken and the job's [`Job::on_busy`] is
/// [`OnBusy::Skip`]; store errors from reading the count. `QueueOne` and `Queue` jobs always
/// pass: their run is queued and waits for a slot.
pub(crate) async fn check_run_now(store: &Arc<dyn SchedulerStore>, job: &Job) -> Result<()> {
    if job.on_busy != OnBusy::Skip {
        return Ok(());
    }
    let slots = SlotState::read(store, job).await?;
    if slots.is_full() {
        return Err(ChrononError::Busy {
            job_id: job.job_id.clone(),
            active: slots.active,
            limit: slots.limit,
        });
    }
    Ok(())
}

/// Set [`RUNS_WAITING_FOR_SLOT`] for `job`: its queued runs beyond the free slots. Emits a
/// `chronon.claim.waiting` debug event when any run waits. Failures are logged and skipped:
/// the gauge is advisory.
pub(crate) async fn report_waiting(
    store: &Arc<dyn SchedulerStore>,
    telemetry: &Arc<dyn TelemetrySink>,
    job: &Job,
) {
    let counts = async {
        let slots = SlotState::read(store, job).await?;
        let queued = store
            .list_runs_after(
                Some(&job.job_id),
                Some(RunStatus::Queued),
                None,
                WAITING_SCAN_CAP,
            )
            .await?
            .len();
        Ok::<_, ChrononError>((slots, i64::try_from(queued).unwrap_or(i64::MAX)))
    }
    .await;
    let (slots, queued) = match counts {
        Ok(counts) => counts,
        Err(e) => {
            tracing::warn!(job_id = %job.job_id, error = %e, "failed to read runs waiting for a slot");
            return;
        }
    };
    let waiting = (queued - slots.free()).max(0);
    if waiting > 0 {
        tracing::debug!(
            event = "chronon.claim.waiting",
            job_id = %job.job_id,
            active = slots.active,
            limit = slots.limit,
            waiting,
            "runs are waiting for a slot"
        );
    }
    #[expect(
        clippy::cast_precision_loss,
        reason = "waiting is a run count capped at WAITING_SCAN_CAP, well inside f64's exact range"
    )]
    telemetry.record_gauge(
        RUNS_WAITING_FOR_SLOT,
        &[("job_name", job.job_name.as_str())],
        waiting as f64,
    );
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::Utc;
    use chronon_backend_mem::InMemorySchedulerStore;
    use chronon_core::models::Run;
    use chronon_telemetry::RecordingSink;

    async fn seeded(
        on_busy: OnBusy,
        limit: i32,
        active: usize,
        queued: usize,
    ) -> (Arc<dyn SchedulerStore>, Job) {
        let store: Arc<dyn SchedulerStore> = Arc::new(InMemorySchedulerStore::new());
        let mut job = Job::new("slots", "noop");
        job.concurrency = limit;
        job.on_busy = on_busy;
        store.upsert_job(&job).await.unwrap();
        for i in 0..active + queued {
            let mut run = Run::for_job(&job.job_id, "noop", Utc::now());
            if i < active {
                run.status = RunStatus::Running;
            }
            store.create_run(&run).await.unwrap();
        }
        (store, job)
    }

    #[tokio::test]
    async fn check_run_now_refuses_full_skip_job() {
        let (store, job) = seeded(OnBusy::Skip, 2, 2, 0).await;
        let err = check_run_now(&store, &job).await.unwrap_err();
        assert!(
            matches!(err, ChrononError::Busy { ref job_id, active: 2, limit: 2 } if *job_id == job.job_id),
            "{err:?}"
        );
    }

    #[tokio::test]
    async fn check_run_now_allows_free_skip_and_full_queue_jobs() {
        let (store, job) = seeded(OnBusy::Skip, 2, 1, 3).await;
        check_run_now(&store, &job).await.unwrap();
        for on_busy in [OnBusy::QueueOne, OnBusy::Queue] {
            let (store, job) = seeded(on_busy, 1, 1, 0).await;
            check_run_now(&store, &job).await.unwrap();
        }
    }

    #[tokio::test]
    async fn report_waiting_sets_gauge_to_queued_beyond_free_slots() {
        let (store, job) = seeded(OnBusy::Queue, 2, 1, 4).await;
        let sink = Arc::new(RecordingSink::new());
        let telemetry: Arc<dyn TelemetrySink> = sink.clone();
        report_waiting(&store, &telemetry, &job).await;
        let gauges = sink.gauges();
        let last = gauges
            .iter()
            .rev()
            .find(|g| g.name == RUNS_WAITING_FOR_SLOT)
            .expect("gauge recorded");
        assert!((last.value - 3.0).abs() < f64::EPSILON, "{last:?}");
    }
}
