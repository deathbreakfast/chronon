//! E2E: a parent spawns 50 children of a child job with Runs at once 5, each child binds its
//! own part and the parent's output, the parent ends Success after the 50th, and `then` runs
//! once. Runs on the in-memory and SQLite stores.

#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::collections::{BTreeSet, HashMap};
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use chronon_backend_mem::InMemorySchedulerStore;
use chronon_backend_sqlite::SqliteSchedulerStore;
use chronon_core::models::{Job, OnBusy, RunStatus, ScheduleKind};
use chronon_core::store::SchedulerStore;
use chronon_core::{ChildPolicy, ChildSpec, Result, ScriptContext};
use chronon_executor::{ScriptDescriptor, ScriptRegistry};
use chronon_runtime::{ChrononBuilder, CoordinatorService, RunControlExt};
use serde_json::{json, Value};

type ScriptFuture = Pin<Box<dyn Future<Output = Result<()>> + Send>>;

const CHILDREN: u32 = 50;
const RUNS_AT_ONCE: i32 = 5;
const SNAPSHOT_AT: &str = "2026-11-24T01:00:00Z";

/// Per test tag: children running now, the most seen at once, and each child's params.
#[derive(Default)]
struct Seen {
    running: usize,
    peak: usize,
    params: Vec<Value>,
}

static SEEN: Mutex<Option<HashMap<String, Seen>>> = Mutex::new(None);

fn with_seen<T>(tag: &str, f: impl FnOnce(&mut Seen) -> T) -> T {
    let mut guard = SEEN.lock().unwrap();
    f(guard
        .get_or_insert_with(HashMap::new)
        .entry(tag.to_string())
        .or_default())
}

#[allow(clippy::needless_pass_by_value)]
fn parent_script(ctx: Box<dyn ScriptContext>, params: Value) -> ScriptFuture {
    Box::pin(async move {
        ctx.set_output("snapshot_at", SNAPSHOT_AT).await?;
        let child_job = params["child_job"].as_str().unwrap_or_default().to_string();
        let set = ctx
            .children(child_job)
            .spawn(ChildSpec::count(CHILDREN))
            .await?;
        assert_eq!(set.count(), CHILDREN);
        // Written after the spawn, so the set never sees it.
        ctx.set_output("snapshot_at", "too-late").await?;
        Ok(())
    })
}

#[allow(clippy::needless_pass_by_value)]
fn part_script(_ctx: Box<dyn ScriptContext>, params: Value) -> ScriptFuture {
    Box::pin(async move {
        let tag = params["tag"].as_str().unwrap_or_default().to_string();
        with_seen(&tag, |seen| {
            seen.running += 1;
            seen.peak = seen.peak.max(seen.running);
            seen.params.push(params.clone());
        });
        tokio::time::sleep(Duration::from_millis(30)).await;
        with_seen(&tag, |seen| seen.running -= 1);
        Ok(())
    })
}

#[allow(clippy::needless_pass_by_value)]
fn report_script(_ctx: Box<dyn ScriptContext>, _params: Value) -> ScriptFuture {
    Box::pin(async { Ok(()) })
}

async fn fifty_children(store: Arc<dyn SchedulerStore>, tag: &str) {
    let mut registry = ScriptRegistry::new();
    registry.register(&ScriptDescriptor::new("e2e_reindex", parent_script));
    registry.register(&ScriptDescriptor::new("e2e_reindex_part", part_script));
    registry.register(&ScriptDescriptor::new("e2e_reindex_report", report_script));
    let coordinator = CoordinatorService::new(Arc::clone(&store));

    let mut parent = Job::new(format!("{tag}-reindex"), "e2e_reindex");
    parent.schedule_kind = ScheduleKind::Manual;
    parent.params_json = json!({"child_job": format!("{tag}-reindex-part")});
    coordinator.upsert_job(parent.clone()).await.unwrap();

    let mut report = Job::new(format!("{tag}-reindex-report"), "e2e_reindex_report");
    report.schedule_kind = ScheduleKind::Child {
        parent_job_id: parent.job_id.clone(),
    };
    report.params_json = json!({"parent": "{parent.run_id}"});
    coordinator.upsert_job(report.clone()).await.unwrap();

    let mut part = Job::new(format!("{tag}-reindex-part"), "e2e_reindex_part");
    part.schedule_kind = ScheduleKind::Child {
        parent_job_id: parent.job_id.clone(),
    };
    part.concurrency = RUNS_AT_ONCE;
    part.on_busy = OnBusy::Queue;
    part.params_json = json!({
        "part": "{child.index}",
        "parts": "{child.count}",
        "since": "{parent.output.snapshot_at}",
        "tag": tag,
    });
    part.set_child_policy(&ChildPolicy {
        then: Some(report.job_id.clone()),
        ..ChildPolicy::default()
    });
    coordinator.upsert_job(part.clone()).await.unwrap();

    let mut chronon = ChrononBuilder::new()
        .scheduler_store(Arc::clone(&store))
        .script_registry(Arc::new(registry))
        .worker("general")
        .build()
        .expect("build worker");
    let shutdown = chronon.shutdown_handle();
    tokio::spawn(async move {
        let _ = chronon.run().await;
    });

    let run_id = coordinator.run_now(&parent.job_id).await.unwrap();
    let started = tokio::time::Instant::now();
    let parent_run = loop {
        let run = store.get_run(&run_id).await.unwrap().expect("parent run");
        if run.status.is_terminal() {
            break run;
        }
        assert!(
            started.elapsed() < Duration::from_secs(60),
            "parent did not finish"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    };
    assert_eq!(
        parent_run.status,
        RunStatus::Success,
        "{:?}",
        parent_run.error_json
    );

    // Every child ran once with its own part and the snapshot published before the spawn.
    let children = store.list_runs_for_job(&part.job_id, 1_000).await.unwrap();
    assert_eq!(children.len(), CHILDREN as usize);
    assert!(children.iter().all(|r| r.status == RunStatus::Success));
    let (peak, params) = with_seen(tag, |seen| (seen.peak, seen.params.clone()));
    assert!(peak <= RUNS_AT_ONCE as usize, "{peak} children ran at once");
    let parts: BTreeSet<u64> = params.iter().map(|p| p["part"].as_u64().unwrap()).collect();
    assert_eq!(parts, (0..u64::from(CHILDREN)).collect());
    for p in &params {
        assert_eq!(p["parts"], json!(CHILDREN));
        assert_eq!(p["since"], json!(SNAPSHOT_AT));
    }

    // The parent ended only after the 50th child.
    let last_child = children.iter().filter_map(|r| r.finished_at).max().unwrap();
    assert!(parent_run.finished_at.unwrap() >= last_child);
    let set = &coordinator.list_child_sets(&run_id).await.unwrap()[0];
    assert_eq!((set.succeeded, set.failed, set.skipped), (CHILDREN, 0, 0));
    assert!(set.settled_at.is_some());

    // `then` ran exactly once, pointing at the parent.
    let started = tokio::time::Instant::now();
    loop {
        let runs = store.list_runs_for_job(&report.job_id, 10).await.unwrap();
        if runs.iter().any(|r| r.status.is_terminal()) {
            break;
        }
        assert!(
            started.elapsed() < Duration::from_secs(20),
            "`then` never ran"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    tokio::time::sleep(Duration::from_millis(300)).await;
    let reports = store.list_runs_for_job(&report.job_id, 10).await.unwrap();
    assert_eq!(reports.len(), 1, "`then` runs once");
    assert_eq!(reports[0].status, RunStatus::Success);
    assert_eq!(reports[0].params_json, json!({"parent": run_id}));

    shutdown.notify_waiters();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn fifty_children_with_runs_at_once_five_mem() {
    fifty_children(Arc::new(InMemorySchedulerStore::new()), "mem").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn fifty_children_with_runs_at_once_five_sqlite() {
    let dir = tempfile::tempdir().unwrap();
    let store = SqliteSchedulerStore::new(dir.path().join("chronon.db"))
        .await
        .unwrap();
    fifty_children(Arc::new(store), "sqlite").await;
}
