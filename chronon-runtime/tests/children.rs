//! Child sets end to end on the in-memory store: spawn, wait, failure rules, parent retry,
//! refused spawns and child actors.

#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::collections::{HashMap, HashSet};
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use chronon_backend_mem::InMemorySchedulerStore;
use chronon_core::models::{Job, OnBusy, Run, RunStatus, ScheduleKind};
use chronon_core::store::SchedulerStore;
use chronon_core::{
    ActAsFuture, ChildActor, ChildPolicy, ChildSpec, ChrononError, ContextFactory,
    JsonScriptContextFactory, OnChildFailure, OnParentRetry, ParentWaits, Result, RetryPolicy,
    ScriptContext, SpawnRefusal,
};
use chronon_executor::{ScriptDescriptor, ScriptRegistry};
use chronon_runtime::{ChrononBuilder, CoordinatorService, RunControlExt};
use serde_json::{json, Value};
use tokio::sync::Notify;

type ScriptFuture = Pin<Box<dyn Future<Output = Result<()>> + Send>>;

/// `{tag}:{index}` of children that already failed once (for "fails once" children).
static FAILED_ONCE: Mutex<Option<HashSet<String>>> = Mutex::new(None);
/// Spawn errors seen by parent scripts, by tag.
static SPAWN_ERRORS: Mutex<Option<HashMap<String, String>>> = Mutex::new(None);

/// Parent: optionally publishes `snapshot_at`, then spawns `count` children or one child per
/// entry of `keys` (with `items`). A spawn error is recorded under `tag` and fails the run.
#[allow(clippy::needless_pass_by_value)]
fn parent_script(ctx: Box<dyn ScriptContext>, params: Value) -> ScriptFuture {
    Box::pin(async move {
        let tag = params["tag"].as_str().unwrap_or_default().to_string();
        if params["output"].as_bool().unwrap_or(false) {
            ctx.set_output("snapshot_at", "2026-11-24T00:00:00Z")
                .await?;
        }
        let child_job = params["child_job"].as_str().unwrap_or_default().to_string();
        let specs: Vec<ChildSpec> = match params["keys"].as_array() {
            Some(keys) => keys
                .iter()
                .map(|k| {
                    let key = k.as_str().unwrap_or_default();
                    ChildSpec::keyed(key).item(params["items"][key].clone())
                })
                .collect(),
            None => vec![ChildSpec::count(
                u32::try_from(params["count"].as_u64().unwrap_or(0)).unwrap_or(0),
            )],
        };
        match ctx.children(child_job).spawn(specs).await {
            Ok(_) => Ok(()),
            Err(e) => {
                SPAWN_ERRORS
                    .lock()
                    .unwrap()
                    .get_or_insert_with(HashMap::new)
                    .insert(tag, format!("{e:?}"));
                Err(e)
            }
        }
    })
}

/// Child: fails when its `i` equals `fail_at` (`-2` fails every child). With `once`, each
/// index fails only the first time.
#[allow(clippy::needless_pass_by_value)]
fn child_script(_ctx: Box<dyn ScriptContext>, params: Value) -> ScriptFuture {
    Box::pin(async move {
        tokio::time::sleep(Duration::from_millis(20)).await;
        let i = params["i"].as_i64().unwrap_or(-1);
        let fail_at = params["fail_at"].as_i64().unwrap_or(-1);
        if fail_at == -2 || i == fail_at {
            if params["once"].as_bool().unwrap_or(false) {
                let key = format!("{}:{i}", params["tag"].as_str().unwrap_or_default());
                let mut seen = FAILED_ONCE.lock().unwrap();
                if !seen.get_or_insert_with(HashSet::new).insert(key) {
                    return Ok(());
                }
            }
            return Err(ChrononError::Internal(format!("child {i} failed")));
        }
        Ok(())
    })
}

#[allow(clippy::needless_pass_by_value)]
fn noop_script(_ctx: Box<dyn ScriptContext>, _params: Value) -> ScriptFuture {
    Box::pin(async { Ok(()) })
}

/// A host factory that lets any actor act as any other.
struct AllowAll;

impl ContextFactory for AllowAll {
    fn build(&self, actor_json: &Value) -> Result<Box<dyn ScriptContext>> {
        JsonScriptContextFactory.build(actor_json)
    }

    fn may_act_as<'a>(&'a self, _parent: &'a Value, _child: &'a Value) -> ActAsFuture<'a> {
        Box::pin(std::future::ready(true))
    }
}

struct Harness {
    store: Arc<dyn SchedulerStore>,
    coordinator: CoordinatorService,
    shutdown: Arc<Notify>,
}

impl Drop for Harness {
    fn drop(&mut self) {
        self.shutdown.notify_waiters();
    }
}

fn start(factory: Option<Arc<dyn ContextFactory>>) -> Harness {
    let store: Arc<dyn SchedulerStore> = Arc::new(InMemorySchedulerStore::new());
    let mut registry = ScriptRegistry::new();
    registry.register(&ScriptDescriptor::new("cj_parent", parent_script));
    registry.register(&ScriptDescriptor::new("cj_child", child_script));
    registry.register(&ScriptDescriptor::new("cj_noop", noop_script));
    let mut builder = ChrononBuilder::new()
        .scheduler_store(Arc::clone(&store))
        .script_registry(Arc::new(registry))
        .worker("general");
    if let Some(factory) = factory {
        builder = builder.context_factory(factory);
    }
    let mut chronon = builder.build().expect("build worker");
    let shutdown = chronon.shutdown_handle();
    tokio::spawn(async move {
        let _ = chronon.run().await;
    });
    Harness {
        coordinator: CoordinatorService::new(Arc::clone(&store)),
        store,
        shutdown,
    }
}

struct Setup {
    parent: Job,
    child: Job,
    then: Job,
}

/// A manual parent job, a child job of it with `policy`, and a `then` job.
async fn jobs(h: &Harness, tag: &str, parent_params: Value, policy: ChildPolicy) -> Setup {
    let mut parent = Job::new(format!("{tag}-parent"), "cj_parent");
    parent.schedule_kind = ScheduleKind::Manual;
    parent.actor_json = json!({"User": "parent"});
    let mut params = parent_params;
    params["tag"] = json!(tag);
    params["child_job"] = json!(format!("{tag}-child"));
    parent.params_json = params;
    h.coordinator.upsert_job(parent.clone()).await.unwrap();

    // `then` is a child job of the parent's job, so it can bind `parent.*`.
    let mut then = Job::new(format!("{tag}-then"), "cj_noop");
    then.schedule_kind = ScheduleKind::Child {
        parent_job_id: parent.job_id.clone(),
    };
    then.params_json = json!({"after": "{parent.run_id}"});
    h.coordinator.upsert_job(then.clone()).await.unwrap();

    let mut child = Job::new(format!("{tag}-child"), "cj_child");
    child.schedule_kind = ScheduleKind::Child {
        parent_job_id: parent.job_id.clone(),
    };
    child.concurrency = 3;
    child.on_busy = OnBusy::Queue;
    child.params_json = json!({
        "i": "{child.index}",
        "fail_at": "{parent.params.fail_at}",
        "once": "{parent.params.once}",
        "tag": "{parent.params.tag}",
    });
    child.set_child_policy(&ChildPolicy {
        then: Some(then.job_id.clone()),
        ..policy
    });
    h.coordinator.upsert_job(child.clone()).await.unwrap();
    Setup {
        parent,
        child,
        then,
    }
}

/// Poll `check` every 25 ms for up to 20 s.
async fn wait_for<F, Fut>(what: &str, mut check: F)
where
    F: FnMut() -> Fut,
    Fut: Future<Output = bool>,
{
    let started = tokio::time::Instant::now();
    while !check().await {
        assert!(
            started.elapsed() < Duration::from_secs(20),
            "timed out waiting for {what}"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
}

async fn runs_of(store: &Arc<dyn SchedulerStore>, job: &Job) -> Vec<Run> {
    store.list_runs_for_job(&job.job_id, 1_000).await.unwrap()
}

async fn wait_terminal(h: &Harness, run_id: &str) -> Run {
    let store = Arc::clone(&h.store);
    let id = run_id.to_string();
    wait_for("parent to finish", || {
        let store = Arc::clone(&store);
        let id = id.clone();
        async move {
            store
                .get_run(&id)
                .await
                .unwrap()
                .is_some_and(|r| r.status.is_terminal())
        }
    })
    .await;
    h.store.get_run(run_id).await.unwrap().unwrap()
}

/// Wait until the `then` job has a finished run, then a moment more to catch a second one.
async fn then_runs(h: &Harness, then: &Job) -> Vec<Run> {
    let store = Arc::clone(&h.store);
    let job = then.clone();
    wait_for("`then` run", || {
        let store = Arc::clone(&store);
        let job = job.clone();
        async move {
            runs_of(&store, &job)
                .await
                .iter()
                .any(|r| r.status.is_terminal())
        }
    })
    .await;
    tokio::time::sleep(Duration::from_millis(200)).await;
    runs_of(&h.store, then).await
}

#[tokio::test]
async fn continue_lets_the_parent_succeed_and_starts_then_once() {
    let h = start(None);
    let s = jobs(
        &h,
        "cont",
        json!({"count": 4, "fail_at": 1, "once": false}),
        ChildPolicy::default(),
    )
    .await;
    let run_id = h.coordinator.run_now(&s.parent.job_id).await.unwrap();
    let parent = wait_terminal(&h, &run_id).await;
    assert_eq!(parent.status, RunStatus::Success, "{:?}", parent.error_json);

    let sets = h.coordinator.list_child_sets(&run_id).await.unwrap();
    assert_eq!(sets.len(), 1);
    let set = &sets[0];
    assert_eq!((set.succeeded, set.failed, set.skipped), (3, 1, 0));
    assert!(set.settled_at.is_some());
    // The parent only finished once every child had.
    let children = h
        .coordinator
        .list_set_runs(&set.set_id, 0, 10)
        .await
        .unwrap();
    assert_eq!(children.len(), 4);
    let last_child = children.iter().filter_map(|r| r.finished_at).max().unwrap();
    assert!(parent.finished_at.unwrap() >= last_child);
    for child in &children {
        assert_eq!(child.actor_json, json!({"User": "parent"}), "Inherit");
        assert_eq!(child.parent_run_id.as_deref(), Some(run_id.as_str()));
        assert_eq!(child.root_run_id.as_deref(), Some(run_id.as_str()));
    }

    let then = then_runs(&h, &s.then).await;
    assert_eq!(then.len(), 1, "then runs once");
    assert_eq!(then[0].params_json, json!({"after": run_id}));
    assert_eq!(then[0].status, RunStatus::Success);
}

#[tokio::test]
async fn fail_parent_waits_for_the_set_then_fails() {
    let h = start(None);
    let s = jobs(
        &h,
        "failp",
        json!({"count": 4, "fail_at": 0, "once": false}),
        ChildPolicy {
            on_child_failure: OnChildFailure::FailParent,
            ..ChildPolicy::default()
        },
    )
    .await;
    let run_id = h.coordinator.run_now(&s.parent.job_id).await.unwrap();
    let parent = wait_terminal(&h, &run_id).await;
    assert_eq!(parent.status, RunStatus::Failed);
    assert!(parent.error_json.unwrap()["message"]
        .as_str()
        .unwrap()
        .contains("1 child runs failed"));
    let set = &h.coordinator.list_child_sets(&run_id).await.unwrap()[0];
    assert_eq!((set.succeeded, set.failed, set.skipped), (3, 1, 0));
    assert!(runs_of(&h.store, &s.child)
        .await
        .iter()
        .all(|r| r.status.is_terminal()));
    assert_eq!(then_runs(&h, &s.then).await.len(), 1);
}

#[tokio::test]
async fn stop_siblings_cancels_queued_children_and_fails_the_parent() {
    let h = start(None);
    let s = jobs(
        &h,
        "stop",
        json!({"count": 8, "fail_at": -2, "once": false}),
        ChildPolicy {
            on_child_failure: OnChildFailure::StopSiblings,
            ..ChildPolicy::default()
        },
    )
    .await;
    let mut child = s.child.clone();
    child.concurrency = 1;
    h.coordinator.upsert_job(child).await.unwrap();

    let run_id = h.coordinator.run_now(&s.parent.job_id).await.unwrap();
    let parent = wait_terminal(&h, &run_id).await;
    assert_eq!(parent.status, RunStatus::Failed);

    let store = Arc::clone(&h.store);
    let rid = run_id.clone();
    wait_for("set to settle", || {
        let store = Arc::clone(&store);
        let rid = rid.clone();
        async move {
            store.list_child_sets_for_run(&rid).await.unwrap()[0]
                .settled_at
                .is_some()
        }
    })
    .await;
    let set = &h.coordinator.list_child_sets(&run_id).await.unwrap()[0];
    assert_eq!(set.finished(), 8);
    assert_eq!(set.succeeded, 0);
    assert!(set.skipped >= 1, "queued siblings were canceled: {set:?}");
    let canceled = runs_of(&h.store, &s.child)
        .await
        .into_iter()
        .filter(|r| r.status == RunStatus::Canceled)
        .count();
    assert_eq!(u32::try_from(canceled).unwrap(), set.skipped);
}

#[tokio::test]
async fn skip_finished_reruns_only_the_failed_child_on_a_parent_retry() {
    let h = start(None);
    let mut s = jobs(
        &h,
        "skip",
        json!({"count": 3, "fail_at": 1, "once": true}),
        ChildPolicy {
            on_child_failure: OnChildFailure::FailParent,
            on_parent_retry: OnParentRetry::SkipFinished,
            ..ChildPolicy::default()
        },
    )
    .await;
    s.parent.set_retry_policy(&RetryPolicy {
        max_attempts: 1,
        base_delay_ms: 10,
        backoff_multiplier: 1.0,
        max_delay_ms: 0,
    });
    h.coordinator.upsert_job(s.parent.clone()).await.unwrap();

    let first_id = h.coordinator.run_now(&s.parent.job_id).await.unwrap();
    let first = wait_terminal(&h, &first_id).await;
    assert_eq!(first.status, RunStatus::Failed);

    let store = Arc::clone(&h.store);
    let parent_job = s.parent.clone();
    wait_for("parent retry to succeed", || {
        let store = Arc::clone(&store);
        let job = parent_job.clone();
        async move {
            runs_of(&store, &job)
                .await
                .iter()
                .any(|r| r.attempt == 2 && r.status == RunStatus::Success)
        }
    })
    .await;
    let retry = runs_of(&h.store, &s.parent)
        .await
        .into_iter()
        .find(|r| r.attempt == 2)
        .unwrap();
    let set = &h.coordinator.list_child_sets(&retry.run_id).await.unwrap()[0];
    assert_eq!(set.count, 3);
    assert_eq!((set.succeeded, set.failed, set.skipped), (1, 0, 2));
    let rerun = h
        .coordinator
        .list_set_runs(&set.set_id, 0, 10)
        .await
        .unwrap();
    assert_eq!(rerun.len(), 1);
    assert_eq!(rerun[0].child_index, Some(1));
    assert_eq!(rerun[0].root_run_id.as_deref(), Some(first_id.as_str()));
    // Three children on the first attempt, one on the retry.
    assert_eq!(runs_of(&h.store, &s.child).await.len(), 4);
}

#[tokio::test]
async fn rerun_all_spawns_every_child_again() {
    let h = start(None);
    let mut s = jobs(
        &h,
        "rerun",
        json!({"count": 3, "fail_at": 1, "once": true}),
        ChildPolicy {
            on_child_failure: OnChildFailure::FailParent,
            on_parent_retry: OnParentRetry::RerunAll,
            ..ChildPolicy::default()
        },
    )
    .await;
    s.parent.set_retry_policy(&RetryPolicy {
        max_attempts: 1,
        base_delay_ms: 10,
        backoff_multiplier: 1.0,
        max_delay_ms: 0,
    });
    h.coordinator.upsert_job(s.parent.clone()).await.unwrap();
    h.coordinator.run_now(&s.parent.job_id).await.unwrap();
    let store = Arc::clone(&h.store);
    let parent_job = s.parent.clone();
    wait_for("parent retry to succeed", || {
        let store = Arc::clone(&store);
        let job = parent_job.clone();
        async move {
            runs_of(&store, &job)
                .await
                .iter()
                .any(|r| r.attempt == 2 && r.status == RunStatus::Success)
        }
    })
    .await;
    assert_eq!(runs_of(&h.store, &s.child).await.len(), 6);
}

#[tokio::test]
async fn parent_never_waits_but_the_set_still_settles() {
    let h = start(None);
    let s = jobs(
        &h,
        "never",
        json!({"count": 3, "fail_at": 0, "once": false}),
        ChildPolicy {
            parent_waits: ParentWaits::Never,
            on_child_failure: OnChildFailure::FailParent,
            ..ChildPolicy::default()
        },
    )
    .await;
    let run_id = h.coordinator.run_now(&s.parent.job_id).await.unwrap();
    let parent = wait_terminal(&h, &run_id).await;
    assert_eq!(
        parent.status,
        RunStatus::Success,
        "Never ignores child failures"
    );
    assert_eq!(then_runs(&h, &s.then).await.len(), 1);
    let set = &h.coordinator.list_child_sets(&run_id).await.unwrap()[0];
    assert!(set.settled_at.is_some());
    assert_eq!(set.failed, 1);
}

#[tokio::test]
async fn spawn_missing_a_parent_output_is_refused_and_writes_nothing() {
    let h = start(None);
    let s = jobs(
        &h,
        "missing",
        json!({"count": 3, "fail_at": -1, "once": false}),
        ChildPolicy::default(),
    )
    .await;
    let mut child = s.child.clone();
    child.params_json = json!({"since": "{parent.output.snapshot_at}"});
    h.coordinator.upsert_job(child).await.unwrap();

    let run_id = h.coordinator.run_now(&s.parent.job_id).await.unwrap();
    let parent = wait_terminal(&h, &run_id).await;
    assert_eq!(parent.status, RunStatus::Failed);
    let err = SPAWN_ERRORS.lock().unwrap().as_ref().unwrap()["missing"].clone();
    assert!(err.starts_with("SpawnRefused"), "{err}");
    assert!(err.contains("parent.output.snapshot_at"), "{err}");
    assert_eq!(
        h.store
            .list_child_sets_for_run(&run_id)
            .await
            .unwrap()
            .len(),
        0
    );
    assert_eq!(runs_of(&h.store, &s.child).await.len(), 0);
}

#[tokio::test]
async fn spawn_refuses_jobs_that_are_not_its_children() {
    let h = start(None);
    let s = jobs(
        &h,
        "notchild",
        json!({"count": 1, "fail_at": -1, "once": false}),
        ChildPolicy::default(),
    )
    .await;
    let mut child = s.child.clone();
    child.schedule_kind = ScheduleKind::Child {
        parent_job_id: "someone-else".into(),
    };
    h.coordinator.upsert_job(child).await.unwrap();
    let run_id = h.coordinator.run_now(&s.parent.job_id).await.unwrap();
    assert_eq!(wait_terminal(&h, &run_id).await.status, RunStatus::Failed);
    let err = SPAWN_ERRORS.lock().unwrap().as_ref().unwrap()["notchild"].clone();
    assert!(
        err.contains(&format!("{:?}", SpawnRefusal::NotAChildOfThisJob)),
        "{err}"
    );
    assert_eq!(runs_of(&h.store, &s.child).await.len(), 0);
}

fn keyed_params() -> Value {
    json!({
        "keys": ["a", "b"],
        "items": {"a": {"actor": {"User": "alice"}}, "b": {"actor": {"User": "bob"}}},
        "fail_at": -1,
        "once": false,
    })
}

#[tokio::test]
async fn from_item_is_refused_when_the_host_says_no() {
    let h = start(None);
    let s = jobs(
        &h,
        "actor-no",
        keyed_params(),
        ChildPolicy {
            actor: ChildActor::FromItem("actor".into()),
            ..ChildPolicy::default()
        },
    )
    .await;
    let run_id = h.coordinator.run_now(&s.parent.job_id).await.unwrap();
    assert_eq!(wait_terminal(&h, &run_id).await.status, RunStatus::Failed);
    let err = SPAWN_ERRORS.lock().unwrap().as_ref().unwrap()["actor-no"].clone();
    assert!(err.starts_with("ActorNotAllowed"), "{err}");
    assert_eq!(
        h.store
            .list_child_sets_for_run(&run_id)
            .await
            .unwrap()
            .len(),
        0
    );
    assert_eq!(runs_of(&h.store, &s.child).await.len(), 0);
}

#[tokio::test]
async fn from_item_uses_each_items_actor_when_the_host_allows_it() {
    let h = start(Some(Arc::new(AllowAll)));
    let s = jobs(
        &h,
        "actor-yes",
        keyed_params(),
        ChildPolicy {
            actor: ChildActor::FromItem("actor".into()),
            ..ChildPolicy::default()
        },
    )
    .await;
    let run_id = h.coordinator.run_now(&s.parent.job_id).await.unwrap();
    let parent = wait_terminal(&h, &run_id).await;
    assert_eq!(parent.status, RunStatus::Success, "{:?}", parent.error_json);
    let mut actors: Vec<Value> = runs_of(&h.store, &s.child)
        .await
        .into_iter()
        .map(|r| r.actor_json)
        .collect();
    actors.sort_by_key(ToString::to_string);
    assert_eq!(
        actors,
        vec![json!({"User": "alice"}), json!({"User": "bob"})]
    );
}
