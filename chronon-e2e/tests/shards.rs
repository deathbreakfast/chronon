//! E2E: sharded jobs walk a cursor in ranges with checkpoints, pause and resume, on the
//! in-memory and SQLite stores with a real embedded runtime (tick + worker slots).

#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, LazyLock, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use chronon_backend_mem::InMemorySchedulerStore;
use chronon_backend_sqlite::SqliteSchedulerStore;
use chronon_core::models::{
    Cursor, CursorOrder, Job, OnShardFailure, RetryPolicy, RunStatus, ScheduleKind, Sharding,
};
use chronon_core::{
    ChrononError, CursorSource, CursorSources, JsonScriptContextFactory, Result, RunTrigger,
    SchedulerStore, ScriptContext,
};
use chronon_executor::{ScriptDescriptor, ScriptRegistry};
use chronon_runtime::{ChrononBuilder, CoordinatorService, RunControlExt};
use serde_json::{json, Value};
use tokio::sync::Notify;

/// Photo ids 1..=23,000, indexed. `Photo.taken_at` exists but isn't indexed.
struct PhotoIds;

#[async_trait]
impl CursorSource for PhotoIds {
    async fn bounds(&self, _field: &str) -> Result<Option<(Value, Value)>> {
        Ok(Some((json!(1), json!(23_000))))
    }
    fn is_indexed(&self, field: &str) -> bool {
        field == "Photo.id"
    }
}

/// What the scripts saw, per job name (each test uses its own job names).
#[derive(Default)]
struct Seen {
    ranges: Vec<(i64, i64)>,
    running: usize,
    max_running: usize,
    resume_from: Vec<(u32, Value, RunTrigger)>,
}

static SEEN: LazyLock<Mutex<HashMap<String, Seen>>> = LazyLock::new(Mutex::default);
/// Jobs whose shard 0 should keep failing.
static FAILING: LazyLock<Mutex<HashMap<String, bool>>> = LazyLock::new(Mutex::default);

fn with_seen<T>(job: &str, f: impl FnOnce(&mut Seen) -> T) -> T {
    f(SEEN.lock().unwrap().entry(job.to_string()).or_default())
}

type ScriptFuture = Pin<Box<dyn Future<Output = Result<()>> + Send>>;

/// Records its range, holding it long enough for shards to overlap.
fn cover(ctx: Box<dyn ScriptContext>, _params: Value) -> ScriptFuture {
    Box::pin(async move {
        let values = ctx.run().clone();
        let job = values.job.name.clone();
        let shard = values.shard.expect("shard values");
        with_seen(&job, |s| {
            s.running += 1;
            s.max_running = s.max_running.max(s.running);
        });
        tokio::time::sleep(Duration::from_millis(150)).await;
        with_seen(&job, |s| {
            s.running -= 1;
            s.ranges
                .push((shard.start.as_i64().unwrap(), shard.end.as_i64().unwrap()));
        });
        Ok(())
    })
}

/// Shard 0 checkpoints 2,500 and fails (see FAILING); every run records the `resume_from` it
/// started with.
fn checkpoint_then_fail(ctx: Box<dyn ScriptContext>, _params: Value) -> ScriptFuture {
    Box::pin(async move {
        let values = ctx.run().clone();
        let job = values.job.name.clone();
        let shard = values.shard.expect("shard values");
        with_seen(&job, |s| {
            s.resume_from
                .push((shard.index, shard.resume_from.clone(), values.run.trigger));
        });
        // Jobs in FAILING fail shard 0 while marked; the others fail only its first attempt.
        let failing = FAILING
            .lock()
            .unwrap()
            .get(&job)
            .copied()
            .unwrap_or(values.run.attempt == 1);
        if shard.index == 0 && failing {
            ctx.checkpoint(json!(2_500)).await?;
            return Err(ChrononError::Internal("shard 0 failed".into()));
        }
        Ok(())
    })
}

#[derive(Clone, Copy, Debug)]
enum Backend {
    Mem,
    Sqlite,
}

struct Harness {
    store: Arc<dyn SchedulerStore>,
    coordinator: CoordinatorService,
    stop: Arc<Notify>,
    task: tokio::task::JoinHandle<Result<()>>,
    _dir: Option<tempfile::TempDir>,
}

impl Harness {
    async fn start(backend: Backend) -> Self {
        let (store, dir): (Arc<dyn SchedulerStore>, _) = match backend {
            Backend::Mem => (Arc::new(InMemorySchedulerStore::new()), None),
            Backend::Sqlite => {
                let dir = tempfile::tempdir().unwrap();
                let store = SqliteSchedulerStore::new(dir.path().join("chronon.db"))
                    .await
                    .unwrap();
                (Arc::new(store), Some(dir))
            }
        };
        let mut registry = ScriptRegistry::new();
        registry.register(&ScriptDescriptor::new("shard_cover", cover));
        registry.register(&ScriptDescriptor::new(
            "shard_checkpoint",
            checkpoint_then_fail,
        ));
        let photos: Arc<dyn CursorSource> = Arc::new(PhotoIds);
        let mut sources = CursorSources::new();
        sources.insert("Photo.id", Arc::clone(&photos));
        sources.insert("Photo.taken_at", Arc::clone(&photos));

        let mut chronon = ChrononBuilder::new()
            .scheduler_store(Arc::clone(&store))
            .context_factory(Arc::new(JsonScriptContextFactory))
            .script_registry(Arc::new(registry))
            .cursor_source("Photo.id", Arc::clone(&photos))
            .cursor_source("Photo.taken_at", photos)
            .embedded()
            .build()
            .unwrap();
        chronon.scheduler.init_partitions().await;
        let stop = chronon.shutdown_handle();
        let task = tokio::spawn(async move { chronon.run().await });
        let coordinator =
            CoordinatorService::new(Arc::clone(&store)).with_cursor_sources(Arc::new(sources));
        Self {
            store,
            coordinator,
            stop,
            task,
            _dir: dir,
        }
    }

    async fn stop(self) {
        self.stop.notify_waiters();
        let _ = tokio::time::timeout(Duration::from_secs(5), self.task).await;
    }

    async fn wait_parent(&self, run_id: &str, want: RunStatus) {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
        loop {
            let run = self.store.get_run(run_id).await.unwrap().unwrap();
            if run.status == want {
                return;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "parent stuck at {:?}, wanted {want:?}: {:?}",
                run.status,
                self.coordinator.get_shard_set(run_id).await
            );
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    }

    async fn wait_paused(&self, run_id: &str) {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
        loop {
            if let Some(summary) = self.coordinator.get_shard_set(run_id).await.unwrap() {
                if summary.set.paused && summary.failed == 1 && summary.running == 0 {
                    return;
                }
            }
            assert!(tokio::time::Instant::now() < deadline, "set never paused");
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    }
}

fn sharded_job(
    name: &str,
    script: &str,
    field: &str,
    rows_per_shard: u32,
    concurrency: i32,
    on_shard_failure: OnShardFailure,
) -> Job {
    let mut job = Job::new(name, script);
    job.schedule_kind = ScheduleKind::Manual;
    job.concurrency = concurrency;
    job.set_sharding(&Sharding {
        cursor: Cursor {
            field: field.into(),
            order: CursorOrder::Ascending,
        },
        rows_per_shard,
        checkpoint_every: 500,
        on_shard_failure,
    });
    job
}

async fn walks_every_id_once_two_at_a_time(backend: Backend) {
    let h = Harness::start(backend).await;
    let name = format!("photo-walk-{backend:?}");
    let job = sharded_job(
        &name,
        "shard_cover",
        "Photo.id",
        5_000,
        2,
        OnShardFailure::Continue,
    );
    h.coordinator.upsert_job(job.clone()).await.unwrap();
    let parent = h.coordinator.run_now(&job.job_id).await.unwrap();
    h.wait_parent(&parent, RunStatus::Success).await;

    let (mut ranges, max_running) = with_seen(&name, |s| (s.ranges.clone(), s.max_running));
    ranges.sort_unstable();
    assert_eq!(ranges.len(), 5, "five shards: {ranges:?}");
    let mut covered = Vec::new();
    for (start, end) in &ranges {
        covered.extend(*start..*end);
    }
    assert_eq!(covered, (1..=23_000).collect::<Vec<i64>>(), "every id once");
    assert!(
        max_running <= 2,
        "never more than 2 at once, saw {max_running}"
    );
    assert_eq!(max_running, 2, "shards overlapped");

    let summary = h.coordinator.get_shard_set(&parent).await.unwrap().unwrap();
    assert_eq!((summary.total, summary.done), (Some(5), 5));
    let shard_runs = h
        .coordinator
        .list_shard_runs(&summary.set.set_id, None, 100)
        .await
        .unwrap();
    assert_eq!(shard_runs.len(), 5);
    assert!(shard_runs.iter().all(|r| r.status == RunStatus::Success));
    h.stop().await;
}

async fn retried_shard_resumes_from_checkpoint(backend: Backend) {
    let h = Harness::start(backend).await;
    let name = format!("photo-retry-{backend:?}");
    let mut job = sharded_job(
        &name,
        "shard_checkpoint",
        "Photo.id",
        5_000,
        2,
        OnShardFailure::PauseAfterRetries,
    );
    job.set_retry_policy(&RetryPolicy {
        max_attempts: 1,
        base_delay_ms: 10,
        backoff_multiplier: 1.0,
        max_delay_ms: 10,
    });
    h.coordinator.upsert_job(job.clone()).await.unwrap();
    let parent = h.coordinator.run_now(&job.job_id).await.unwrap();
    h.wait_parent(&parent, RunStatus::Success).await;

    let seen = with_seen(&name, |s| s.resume_from.clone());
    let shard0: Vec<_> = seen.iter().filter(|(i, _, _)| *i == 0).collect();
    assert_eq!(shard0.len(), 2, "first attempt and one retry: {seen:?}");
    assert_eq!(shard0[0].1, json!(1));
    assert_eq!(shard0[0].2, RunTrigger::Shard);
    assert_eq!(shard0[1].1, json!(2_500));
    assert_eq!(shard0[1].2, RunTrigger::Retry);
    h.stop().await;
}

async fn pause_after_retries_then_resume(backend: Backend) {
    let h = Harness::start(backend).await;
    let name = format!("photo-pause-{backend:?}");
    FAILING.lock().unwrap().insert(name.clone(), true);
    let mut job = sharded_job(
        &name,
        "shard_checkpoint",
        "Photo.id",
        5_000,
        2,
        OnShardFailure::PauseAfterRetries,
    );
    job.set_retry_policy(&RetryPolicy {
        max_attempts: 1,
        base_delay_ms: 10,
        backoff_multiplier: 1.0,
        max_delay_ms: 10,
    });
    h.coordinator.upsert_job(job.clone()).await.unwrap();
    let parent = h.coordinator.run_now(&job.job_id).await.unwrap();

    h.wait_paused(&parent).await;
    let summary = h.coordinator.get_shard_set(&parent).await.unwrap().unwrap();
    assert_eq!(
        h.store.get_run(&parent).await.unwrap().unwrap().status,
        RunStatus::Running
    );
    assert!(summary.done < 5, "hand-out stopped: {summary:?}");
    assert_eq!(summary.furthest_checkpoint, Some(json!(2_500)));

    FAILING.lock().unwrap().insert(name.clone(), false);
    h.coordinator.resume_set(&summary.set.set_id).await.unwrap();
    h.wait_parent(&parent, RunStatus::Success).await;

    let seen = with_seen(&name, |s| s.resume_from.clone());
    let shard0: Vec<_> = seen.iter().filter(|(i, _, _)| *i == 0).collect();
    assert_eq!(shard0.len(), 3, "two failed attempts, one after resume");
    assert_eq!(shard0[2].1, json!(2_500), "resumed from its checkpoint");
    let summary = h.coordinator.get_shard_set(&parent).await.unwrap().unwrap();
    assert_eq!((summary.done, summary.failed), (5, 0));
    h.stop().await;
}

async fn saving_unindexed_or_unknown_field_fails(backend: Backend) {
    let h = Harness::start(backend).await;
    for field in ["Photo.taken_at", "Album.id"] {
        let job = sharded_job(
            &format!("photo-bad-{field}-{backend:?}"),
            "shard_cover",
            field,
            5_000,
            2,
            OnShardFailure::Continue,
        );
        let err = h.coordinator.upsert_job(job.clone()).await.unwrap_err();
        assert!(
            matches!(err, ChrononError::Cursor { field: ref f, .. } if f == field),
            "{field}: {err}"
        );
        assert!(h.store.get_job(&job.job_id).await.unwrap().is_none());
    }
    h.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn mem_walks_every_id_once_two_at_a_time() {
    walks_every_id_once_two_at_a_time(Backend::Mem).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn sqlite_walks_every_id_once_two_at_a_time() {
    walks_every_id_once_two_at_a_time(Backend::Sqlite).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn mem_retried_shard_resumes_from_checkpoint() {
    retried_shard_resumes_from_checkpoint(Backend::Mem).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn sqlite_retried_shard_resumes_from_checkpoint() {
    retried_shard_resumes_from_checkpoint(Backend::Sqlite).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn mem_pause_after_retries_then_resume() {
    pause_after_retries_then_resume(Backend::Mem).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn sqlite_pause_after_retries_then_resume() {
    pause_after_retries_then_resume(Backend::Sqlite).await;
}

#[tokio::test]
async fn mem_saving_unindexed_or_unknown_field_fails() {
    saving_unindexed_or_unknown_field_fails(Backend::Mem).await;
}

#[tokio::test]
async fn sqlite_saving_unindexed_or_unknown_field_fails() {
    saving_unindexed_or_unknown_field_fails(Backend::Sqlite).await;
}
