//! Embedded deployment: coordinator tick + worker in one process.

use std::sync::atomic::AtomicBool;
use std::sync::Arc;

use chronon_core::CursorSources;
use chronon_executor::Executor;
use chronon_scheduler::{run_coordinator_tick_loop, Scheduler};
use chronon_telemetry::TelemetrySink;
use tokio::sync::Notify;

use crate::retention::{run_retention_loop, RunRetention};
use crate::worker::run_worker_loop;

/// Run coordinator tick and worker loops in one process until `shutdown` is notified.
///
/// Called from [`Chronon::run`](crate::Chronon::run) for [`DeploymentShape::Embedded`](crate::DeploymentShape::Embedded).
pub async fn run_embedded_loops(
    scheduler: Arc<Scheduler>,
    executor: Arc<Executor>,
    telemetry: Arc<dyn TelemetrySink>,
    cursor_sources: Arc<CursorSources>,
    retention: RunRetention,
    shutdown: Arc<Notify>,
) {
    scheduler.init_partitions().await;

    let store = scheduler.store();
    let instance_id = scheduler.instance_id().to_string();
    let assigner = scheduler.assigner();
    let pool = chronon_scheduler::worker_pool_from_env();

    let tick_shutdown = Arc::clone(&shutdown);
    let tick_store = Arc::clone(&store);
    let tick_telemetry = Arc::clone(&telemetry);
    let tick_instance = instance_id.clone();
    let tick_assigner = Arc::clone(&assigner);
    // Embedded hosts are always the sole ticker in their process; leadership doesn't apply.
    let tick_is_leader = Arc::new(AtomicBool::new(true));
    tokio::spawn(async move {
        run_coordinator_tick_loop(
            tick_store,
            tick_telemetry,
            tick_instance,
            tick_assigner,
            tick_is_leader,
            tick_shutdown,
        )
        .await;
    });

    // The embedded host is also the only node that could delete history.
    tokio::spawn(run_retention_loop(
        Arc::clone(&store),
        retention,
        Arc::new(AtomicBool::new(true)),
        Arc::clone(&shutdown),
    ));

    run_worker_loop(
        store,
        executor,
        telemetry,
        cursor_sources,
        pool,
        instance_id,
        shutdown,
    )
    .await;
}
