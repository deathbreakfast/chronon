//! Run persistence and worker claim helpers.
//!
//! Internal — used by [`SqlSchedulerStore`](crate::SqlSchedulerStore); not a stable public API.

use chrono::{DateTime, Duration, Utc};

use chronon_core::error::{ChrononError, Result};
use chronon_core::models::{Run, RunKey, RunStatus};

use crate::backend::SqlDialect;
use crate::error_map::map_err;
use crate::row::{row_to_run, run_status_to_str, RunRow};
use crate::{bind_sql, sql_execute, sql_fetch_all_map, sql_fetch_optional_map, SqlSchedulerStore};

/// `INSERT` for one run row; bind it with [`bind_run_insert!`].
pub(crate) const INSERT_RUN_SQL: &str = "INSERT INTO chronon_run (
    run_id, job_id, script_name, parent_run_id, root_run_id, child_index, child_set_id,
    scheduled_for, started_at, finished_at, duration_ms, status, attempt,
    instance_id, placement_json, pool_id, actor_json, params_json, run_values_json,
    outputs_json, stdout_text, stderr_text, error_json, stats_json, claimed_by,
    claim_lease_until
) VALUES (
    ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?
)";

/// Bind a [`RunRow`] to a query built from [`INSERT_RUN_SQL`].
macro_rules! bind_run_insert {
    ($q:expr, $row:expr) => {
        $q.bind(&$row.run_id)
            .bind(&$row.job_id)
            .bind(&$row.script_name)
            .bind(&$row.parent_run_id)
            .bind(&$row.root_run_id)
            .bind($row.child_index)
            .bind(&$row.child_set_id)
            .bind($row.scheduled_for)
            .bind($row.started_at)
            .bind($row.finished_at)
            .bind($row.duration_ms)
            .bind(&$row.status)
            .bind($row.attempt)
            .bind(&$row.instance_id)
            .bind(&$row.placement_json)
            .bind(&$row.pool_id)
            .bind(&$row.actor_json)
            .bind(&$row.params_json)
            .bind(&$row.run_values_json)
            .bind(&$row.outputs_json)
            .bind(&$row.stdout_text)
            .bind(&$row.stderr_text)
            .bind(&$row.error_json)
            .bind(&$row.stats_json)
            .bind(&$row.claimed_by)
            .bind($row.claim_lease_until)
    };
}
pub(crate) use bind_run_insert;

/// Map a unique-constraint failure on insert to a `duplicate run_id` storage error.
pub(crate) fn map_duplicate_run(err: ChrononError, run_id: &str) -> ChrononError {
    match err {
        ChrononError::StorageError { message, .. }
            if message.contains("UNIQUE")
                || message.contains("unique")
                || message.contains("duplicate") =>
        {
            ChrononError::storage(format!("duplicate run_id: {run_id}"))
        }
        other => other,
    }
}

pub(crate) async fn create_run(store: &SqlSchedulerStore, run: &Run) -> Result<()> {
    let row = RunRow::from_model(run)?;
    let sql = bind_sql(store.dialect, INSERT_RUN_SQL);
    let result = async { sql_execute!(store, &sql, |q| bind_run_insert!(q, row)) }.await;
    result.map_err(|e| map_duplicate_run(e, &run.run_id))
}

pub(crate) async fn update_run(store: &SqlSchedulerStore, run: &Run) -> Result<()> {
    let row = RunRow::from_model(run)?;
    let sql = bind_sql(
        store.dialect,
        "UPDATE chronon_run SET
            job_id = ?, script_name = ?, parent_run_id = ?, root_run_id = ?, child_index = ?,
            child_set_id = ?, scheduled_for = ?, started_at = ?, finished_at = ?, duration_ms = ?, status = ?,
            attempt = ?, instance_id = ?, placement_json = ?, pool_id = ?, actor_json = ?,
            params_json = ?, run_values_json = ?, stdout_text = ?, stderr_text = ?, error_json = ?, stats_json = ?,
            claimed_by = ?, claim_lease_until = ?
         WHERE run_id = ?",
    );
    sql_execute!(store, &sql, |q| {
        q.bind(&row.job_id)
            .bind(&row.script_name)
            .bind(&row.parent_run_id)
            .bind(&row.root_run_id)
            .bind(row.child_index)
            .bind(&row.child_set_id)
            .bind(row.scheduled_for)
            .bind(row.started_at)
            .bind(row.finished_at)
            .bind(row.duration_ms)
            .bind(&row.status)
            .bind(row.attempt)
            .bind(&row.instance_id)
            .bind(&row.placement_json)
            .bind(&row.pool_id)
            .bind(&row.actor_json)
            .bind(&row.params_json)
            .bind(&row.run_values_json)
            .bind(&row.stdout_text)
            .bind(&row.stderr_text)
            .bind(&row.error_json)
            .bind(&row.stats_json)
            .bind(&row.claimed_by)
            .bind(row.claim_lease_until)
            .bind(&row.run_id)
    })?;
    if get_run(store, &run.run_id).await?.is_none() {
        return Err(ChrononError::RunNotFound(run.run_id.clone()));
    }
    Ok(())
}

pub(crate) async fn get_run(store: &SqlSchedulerStore, run_id: &str) -> Result<Option<Run>> {
    let sql = bind_sql(store.dialect, "SELECT * FROM chronon_run WHERE run_id = ?");
    sql_fetch_optional_map!(store, &sql, |q| q.bind(run_id), |r| row_to_run(&r))
}

pub(crate) async fn list_runs_for_job(
    store: &SqlSchedulerStore,
    job_id: &str,
    limit: usize,
) -> Result<Vec<Run>> {
    let sql = bind_sql(
        store.dialect,
        "SELECT * FROM chronon_run WHERE job_id = ? ORDER BY scheduled_for DESC LIMIT ?",
    );
    let limit = i64::try_from(limit).unwrap_or(i64::MAX);
    sql_fetch_all_map!(store, &sql, |q| q.bind(job_id).bind(limit), |r| row_to_run(
        r
    ))
}

pub(crate) async fn list_runs_filtered(
    store: &SqlSchedulerStore,
    job_id: Option<&str>,
    status: Option<RunStatus>,
    offset: usize,
    limit: usize,
) -> Result<Vec<Run>> {
    let offset = i64::try_from(offset).unwrap_or(i64::MAX);
    let limit = i64::try_from(limit).unwrap_or(i64::MAX);
    match (job_id, status) {
        (Some(job_id), Some(status)) => {
            let sql = bind_sql(
                store.dialect,
                "SELECT * FROM chronon_run WHERE job_id = ? AND status = ?
                 ORDER BY scheduled_for DESC, run_id DESC LIMIT ? OFFSET ?",
            );
            sql_fetch_all_map!(
                store,
                &sql,
                |q| {
                    q.bind(job_id)
                        .bind(run_status_to_str(status))
                        .bind(limit)
                        .bind(offset)
                },
                |r| row_to_run(r)
            )
        }
        (Some(job_id), None) => {
            let sql = bind_sql(
                store.dialect,
                "SELECT * FROM chronon_run WHERE job_id = ?
                 ORDER BY scheduled_for DESC, run_id DESC LIMIT ? OFFSET ?",
            );
            sql_fetch_all_map!(
                store,
                &sql,
                |q| q.bind(job_id).bind(limit).bind(offset),
                |r| { row_to_run(r) }
            )
        }
        (None, Some(status)) => {
            let sql = bind_sql(
                store.dialect,
                "SELECT * FROM chronon_run WHERE status = ?
                 ORDER BY scheduled_for DESC, run_id DESC LIMIT ? OFFSET ?",
            );
            sql_fetch_all_map!(
                store,
                &sql,
                |q| { q.bind(run_status_to_str(status)).bind(limit).bind(offset) },
                |r| row_to_run(r)
            )
        }
        (None, None) => {
            let sql = bind_sql(
                store.dialect,
                "SELECT * FROM chronon_run ORDER BY scheduled_for DESC, run_id DESC LIMIT ? OFFSET ?",
            );
            sql_fetch_all_map!(store, &sql, |q| q.bind(limit).bind(offset), |r| row_to_run(
                r
            ))
        }
    }
}

/// Keyset listing. Filters are added to `WHERE` only when present so the planner can use
/// `chronon_run_job_id` or `chronon_run_scheduled_for_run_id`. The cursor predicate is written
/// as an expanded `OR` instead of a row-value comparison so it reads the same on every SQLite
/// version.
pub(crate) async fn list_runs_after(
    store: &SqlSchedulerStore,
    job_id: Option<&str>,
    status: Option<RunStatus>,
    after: Option<&RunKey>,
    limit: usize,
) -> Result<Vec<Run>> {
    let limit = i64::try_from(limit).unwrap_or(i64::MAX);
    let status = status.map(run_status_to_str);
    let mut clauses: Vec<&str> = Vec::new();
    if job_id.is_some() {
        clauses.push("job_id = ?");
    }
    if status.is_some() {
        clauses.push("status = ?");
    }
    if after.is_some() {
        clauses.push("(scheduled_for < ? OR (scheduled_for = ? AND run_id < ?))");
    }
    let where_sql = if clauses.is_empty() {
        String::new()
    } else {
        format!(" WHERE {}", clauses.join(" AND "))
    };
    let sql = bind_sql(
        store.dialect,
        &format!(
            "SELECT * FROM chronon_run{where_sql}
             ORDER BY scheduled_for DESC, run_id DESC LIMIT ?"
        ),
    );
    sql_fetch_all_map!(
        store,
        &sql,
        |q| {
            let q = match job_id {
                Some(job_id) => q.bind(job_id),
                None => q,
            };
            let q = match status {
                Some(status) => q.bind(status),
                None => q,
            };
            let q = match after {
                Some(key) => q
                    .bind(key.scheduled_for)
                    .bind(key.scheduled_for)
                    .bind(key.run_id.as_str()),
                None => q,
            };
            q.bind(limit)
        },
        |r| row_to_run(r)
    )
}

pub(crate) async fn list_runs_for_set(
    store: &SqlSchedulerStore,
    set_id: &str,
    after: Option<&RunKey>,
    limit: usize,
) -> Result<Vec<Run>> {
    let limit = i64::try_from(limit).unwrap_or(i64::MAX);
    let keyset = if after.is_some() {
        " AND (scheduled_for < ? OR (scheduled_for = ? AND run_id < ?))"
    } else {
        ""
    };
    let sql = bind_sql(
        store.dialect,
        &format!(
            "SELECT * FROM chronon_run WHERE child_set_id = ?{keyset}
             ORDER BY scheduled_for DESC, run_id DESC LIMIT ?"
        ),
    );
    sql_fetch_all_map!(
        store,
        &sql,
        |q| {
            let q = q.bind(set_id);
            let q = match after {
                Some(key) => q
                    .bind(key.scheduled_for)
                    .bind(key.scheduled_for)
                    .bind(key.run_id.as_str()),
                None => q,
            };
            q.bind(limit)
        },
        |r| row_to_run(r)
    )
}

/// `true` when the run aliased `{run}` may take a slot: it has no job, its job row is gone, or
/// the job's Claimed + Running count is under its current `concurrency`. Uses the
/// `chronon_run_job_status` index for the count. A shard set's parent run stays Running while
/// its shards go, so it isn't counted.
fn slot_free_predicate(run: &str) -> String {
    format!(
        "({run}.job_id IS NULL OR (
            SELECT COUNT(*) FROM chronon_run active
            WHERE active.job_id = {run}.job_id AND active.status IN ('claimed', 'running')
              AND NOT EXISTS (
                SELECT 1 FROM chronon_shard_set shard_set
                WHERE shard_set.parent_run_id = active.run_id
              )
        ) < COALESCE(
            (SELECT job.concurrency FROM chronon_job job WHERE job.job_id = {run}.job_id),
            2147483647
        ))"
    )
}

/// Pool filter for a claim, decided before the SQL is built.
///
/// A bound `? = 'general'` test inside the statement hides the pool from the planner, so
/// SQLite skipped `chronon_run_queued_pool` and walked every past run instead.
#[derive(Clone, Copy)]
enum PoolFilter<'a> {
    /// The `general` pool: rows with `pool_id = 'general'` or no pool at all.
    General,
    /// Any other pool, matched exactly.
    Named(&'a str),
}

impl<'a> PoolFilter<'a> {
    fn of(pool_id: &'a str) -> Self {
        if pool_id == "general" {
            Self::General
        } else {
            Self::Named(pool_id)
        }
    }

    /// The pool predicate for the run aliased `{run}`. `Named` binds the pool id once.
    fn predicate(self, run: &str) -> String {
        match self {
            Self::General => format!("({run}.pool_id = 'general' OR {run}.pool_id IS NULL)"),
            Self::Named(_) => format!("{run}.pool_id = ?"),
        }
    }

    /// The value `Named` binds, if any.
    const fn bind_value(self) -> Option<&'a str> {
        match self {
            Self::General => None,
            Self::Named(pool_id) => Some(pool_id),
        }
    }
}

/// Claim filters shared by every claim statement, for the run aliased `{run}` with pool
/// predicate `pool`. Binds, in order: `now`, `now`, then whatever `pool` binds.
fn claimable_predicate(run: &str, pool: &str) -> String {
    format!(
        "{run}.status = 'queued'
          AND {run}.scheduled_for <= ?
          AND ({run}.claim_lease_until IS NULL OR {run}.claim_lease_until <= ?)
          AND {pool}
          AND {slot}",
        slot = slot_free_predicate(run)
    )
}

/// SQLite: the subquery that picks the earliest claimable run of `filter`'s pool.
///
/// Every branch is an equality on `pool_id` (or `pool_id IS NULL`) plus `status = 'queued'`,
/// so it walks `chronon_run_queued_pool` in `scheduled_for` order. The `general` pool is two
/// such branches joined with `UNION ALL`; the outer query keeps the earlier of their picks.
/// Binds `now`, `now` and the pool id (if named) once per branch.
#[doc(hidden)]
pub fn sqlite_pick_next_sql(filter_general: bool) -> String {
    let branch = |pool: &str| {
        format!(
            "SELECT * FROM (
                SELECT r.run_id, r.scheduled_for FROM chronon_run r
                WHERE {claimable}
                ORDER BY r.scheduled_for ASC
                LIMIT 1
             )",
            claimable = claimable_predicate("r", pool)
        )
    };
    if filter_general {
        format!(
            "SELECT run_id FROM (
                {general}
                UNION ALL
                {unset}
             )
             ORDER BY scheduled_for ASC
             LIMIT 1",
            general = branch("r.pool_id = 'general'"),
            unset = branch("r.pool_id IS NULL"),
        )
    } else {
        format!(
            "SELECT run_id FROM ({named})",
            named = branch("r.pool_id = ?")
        )
    }
}

/// SQLite: one conditional `UPDATE`. SQLite has a single writer, so the slot count and the
/// claim can't interleave with another claim. Binds: `worker_id`, `lease_until`, then
/// [`sqlite_pick_next_sql`]'s.
fn sqlite_claim_next_sql(filter: PoolFilter<'_>) -> String {
    format!(
        "UPDATE chronon_run SET
            status = 'claimed',
            claimed_by = ?,
            claim_lease_until = ?
         WHERE run_id = ({pick})
         RETURNING *",
        pick = sqlite_pick_next_sql(matches!(filter, PoolFilter::General))
    )
}

/// SQLite: claim one run by id. Binds: `worker_id`, `lease_until`, `run_id`, then
/// [`claimable_predicate`]'s.
fn sqlite_claim_by_id_sql(filter: PoolFilter<'_>) -> String {
    format!(
        "UPDATE chronon_run SET
            status = 'claimed',
            claimed_by = ?,
            claim_lease_until = ?
         WHERE run_id = ?
           AND {claimable}
         RETURNING *",
        claimable = claimable_predicate("chronon_run", &filter.predicate("chronon_run"))
    )
}

/// Which queued run a claim targets.
#[derive(Clone, Copy)]
enum ClaimTarget<'a> {
    /// The earliest due run of the pool whose job has a free slot.
    Next,
    /// This run only.
    ById(&'a str),
}

/// Postgres retries when the candidate's job filled up between picking and locking. The next
/// pick sees the claim that filled it and moves on to another job's run.
const PG_CLAIM_ATTEMPTS: usize = 4;

async fn sqlite_claim(
    pool: &sqlx::SqlitePool,
    target: ClaimTarget<'_>,
    filter: PoolFilter<'_>,
    worker_id: &str,
    now: DateTime<Utc>,
    lease_until: DateTime<Utc>,
) -> Result<Option<Run>> {
    let row = match target {
        ClaimTarget::Next => {
            let sql = sqlite_claim_next_sql(filter);
            let q = sqlx::query(&sql).bind(worker_id).bind(lease_until);
            let q = match filter {
                PoolFilter::General => q.bind(now).bind(now).bind(now).bind(now),
                PoolFilter::Named(pool_id) => q.bind(now).bind(now).bind(pool_id),
            };
            q.fetch_optional(pool).await
        }
        ClaimTarget::ById(run_id) => {
            let sql = sqlite_claim_by_id_sql(filter);
            let q = sqlx::query(&sql)
                .bind(worker_id)
                .bind(lease_until)
                .bind(run_id)
                .bind(now)
                .bind(now);
            match filter.bind_value() {
                Some(pool_id) => q.bind(pool_id),
                None => q,
            }
            .fetch_optional(pool)
            .await
        }
    }
    .map_err(map_err)?;
    row.map(|r| row_to_run(&r)).transpose()
}

/// Postgres: claim inside a transaction so two workers can't both take a job's last slot.
///
/// Under `READ COMMITTED` a single `UPDATE` counts active runs from its own snapshot, so two
/// concurrent claims could each see a free slot. Instead: pick and lock a candidate
/// (`FOR UPDATE SKIP LOCKED`), lock its job row (claims of one job take turns), recount in a
/// new statement (which sees every committed claim), and only then mark it claimed.
async fn postgres_claim(
    pool: &sqlx::PgPool,
    target: ClaimTarget<'_>,
    filter: PoolFilter<'_>,
    worker_id: &str,
    now: DateTime<Utc>,
    lease_until: DateTime<Utc>,
) -> Result<Option<Run>> {
    use sqlx::Row;

    // One statement per pick: Postgres allows no row lock under `UNION`. The `general` pool's
    // `OR` stays on `pool_id` alone, so the planner can still use the partial
    // `chronon_run_queued_pool` index (a bitmap OR over two index scans of queued rows).
    let claimable = claimable_predicate("r", &filter.predicate("r"));
    let pick_next = bind_sql(
        SqlDialect::Postgres,
        &format!(
            "SELECT r.run_id, r.job_id FROM chronon_run r
             WHERE {claimable}
             ORDER BY r.scheduled_for ASC
             LIMIT 1 FOR UPDATE OF r SKIP LOCKED"
        ),
    );
    let pick_by_id = bind_sql(
        SqlDialect::Postgres,
        &format!(
            "SELECT r.run_id, r.job_id FROM chronon_run r
             WHERE r.run_id = ? AND {claimable}
             FOR UPDATE OF r SKIP LOCKED"
        ),
    );
    for _ in 0..PG_CLAIM_ATTEMPTS {
        let mut tx = pool.begin().await.map_err(map_err)?;
        let picked = match target {
            ClaimTarget::Next => {
                let q = sqlx::query(&pick_next).bind(now).bind(now);
                match filter.bind_value() {
                    Some(pool_id) => q.bind(pool_id),
                    None => q,
                }
                .fetch_optional(&mut *tx)
                .await
            }
            ClaimTarget::ById(run_id) => {
                let q = sqlx::query(&pick_by_id).bind(run_id).bind(now).bind(now);
                match filter.bind_value() {
                    Some(pool_id) => q.bind(pool_id),
                    None => q,
                }
                .fetch_optional(&mut *tx)
                .await
            }
        }
        .map_err(map_err)?;
        let Some(picked) = picked else {
            return Ok(None);
        };
        let run_id: String = picked.try_get("run_id").map_err(map_err)?;
        let job_id: Option<String> = picked.try_get("job_id").map_err(map_err)?;

        if let Some(job_id) = job_id.as_deref() {
            let limit: Option<i32> = sqlx::query_scalar(
                "SELECT concurrency FROM chronon_job WHERE job_id = $1 FOR UPDATE",
            )
            .bind(job_id)
            .fetch_optional(&mut *tx)
            .await
            .map_err(map_err)?;
            if let Some(limit) = limit {
                let active: i64 = sqlx::query_scalar(
                    "SELECT COUNT(*) FROM chronon_run active
                     WHERE active.job_id = $1 AND active.status IN ('claimed', 'running')
                       AND NOT EXISTS (
                         SELECT 1 FROM chronon_shard_set shard_set
                         WHERE shard_set.parent_run_id = active.run_id
                       )",
                )
                .bind(job_id)
                .fetch_one(&mut *tx)
                .await
                .map_err(map_err)?;
                if active >= i64::from(limit) {
                    tx.rollback().await.map_err(map_err)?;
                    match target {
                        ClaimTarget::Next => continue,
                        ClaimTarget::ById(_) => return Ok(None),
                    }
                }
            }
        }

        let row = sqlx::query(
            "UPDATE chronon_run SET status = 'claimed', claimed_by = $1, claim_lease_until = $2
             WHERE run_id = $3
             RETURNING *",
        )
        .bind(worker_id)
        .bind(lease_until)
        .bind(&run_id)
        .fetch_one(&mut *tx)
        .await
        .map_err(map_err)?;
        let run = row_to_run(&row)?;
        tx.commit().await.map_err(map_err)?;
        return Ok(Some(run));
    }
    Ok(None)
}

async fn claim(
    store: &SqlSchedulerStore,
    target: ClaimTarget<'_>,
    pool_id: &str,
    worker_id: &str,
    now: DateTime<Utc>,
    lease_ttl_secs: i64,
) -> Result<Option<Run>> {
    let lease_until = now + Duration::seconds(lease_ttl_secs);
    let filter = PoolFilter::of(pool_id);
    match &store.pool {
        crate::SqlPool::Sqlite(pool) => {
            sqlite_claim(pool, target, filter, worker_id, now, lease_until).await
        }
        crate::SqlPool::Postgres(pool) => {
            postgres_claim(pool, target, filter, worker_id, now, lease_until).await
        }
    }
}

pub(crate) async fn claim_next_queued(
    store: &SqlSchedulerStore,
    pool_id: &str,
    worker_id: &str,
    now: DateTime<Utc>,
    lease_ttl_secs: i64,
) -> Result<Option<Run>> {
    claim(
        store,
        ClaimTarget::Next,
        pool_id,
        worker_id,
        now,
        lease_ttl_secs,
    )
    .await
}

pub(crate) async fn claim_run_by_id(
    store: &SqlSchedulerStore,
    run_id: &str,
    pool_id: &str,
    worker_id: &str,
    now: DateTime<Utc>,
    lease_ttl_secs: i64,
) -> Result<Option<Run>> {
    claim(
        store,
        ClaimTarget::ById(run_id),
        pool_id,
        worker_id,
        now,
        lease_ttl_secs,
    )
    .await
}

/// Claims each id in turn. One multi-row `UPDATE` could hand out more of a job's slots than it
/// has, so every id goes through the per-run slot check.
pub(crate) async fn claim_runs_by_ids(
    store: &SqlSchedulerStore,
    run_ids: &[&str],
    pool_id: &str,
    worker_id: &str,
    now: DateTime<Utc>,
    lease_ttl_secs: i64,
) -> Result<Vec<Run>> {
    let mut claimed = Vec::new();
    for run_id in run_ids {
        if let Some(run) =
            claim_run_by_id(store, run_id, pool_id, worker_id, now, lease_ttl_secs).await?
        {
            claimed.push(run);
        }
    }
    Ok(claimed)
}

pub(crate) async fn renew_run_lease(
    store: &SqlSchedulerStore,
    run_id: &str,
    worker_id: &str,
    now: DateTime<Utc>,
    lease_ttl_secs: i64,
) -> Result<bool> {
    let lease_until = now + Duration::seconds(lease_ttl_secs);
    let sql = bind_sql(
        store.dialect,
        "UPDATE chronon_run SET claim_lease_until = ?
         WHERE run_id = ?
           AND claimed_by = ?
           AND status IN ('claimed', 'running')",
    );
    let rows = match &store.pool {
        crate::SqlPool::Sqlite(pool) => sqlx::query(&sql)
            .bind(lease_until)
            .bind(run_id)
            .bind(worker_id)
            .execute(pool)
            .await
            .map_err(map_err)?
            .rows_affected(),
        crate::SqlPool::Postgres(pool) => sqlx::query(&sql)
            .bind(lease_until)
            .bind(run_id)
            .bind(worker_id)
            .execute(pool)
            .await
            .map_err(map_err)?
            .rows_affected(),
    };
    Ok(rows > 0)
}

/// Requeue runs whose worker lease ran out. The `status IN (...)` text matches the partial
/// index `chronon_run_active_lease`, so the sweep reads only claimed and running runs.
#[doc(hidden)]
pub const RECLAIM_EXPIRED_LEASES_SQL: &str = "UPDATE chronon_run SET
            status = 'queued',
            claimed_by = NULL,
            claim_lease_until = NULL,
            started_at = NULL
         WHERE status IN ('claimed', 'running')
           AND claim_lease_until IS NOT NULL
           AND claim_lease_until <= ?
         RETURNING run_id";

pub(crate) async fn reclaim_expired_run_leases(
    store: &SqlSchedulerStore,
    now: DateTime<Utc>,
) -> Result<Vec<String>> {
    let sql = bind_sql(store.dialect, RECLAIM_EXPIRED_LEASES_SQL);
    let rows: Vec<(String,)> = match &store.pool {
        crate::SqlPool::Sqlite(pool) => sqlx::query_as(&sql)
            .bind(now)
            .fetch_all(pool)
            .await
            .map_err(map_err)?,
        crate::SqlPool::Postgres(pool) => sqlx::query_as(&sql)
            .bind(now)
            .fetch_all(pool)
            .await
            .map_err(map_err)?,
    };
    Ok(rows.into_iter().map(|(id,)| id).collect())
}

/// Pick up to `limit` finished runs that ended before the cutoff and whose run tree is settled.
/// Binds: `cutoff`, `limit`.
///
/// The `status IN (...)` and `COALESCE(...)` text matches the partial index
/// `chronon_run_finished`. The tree checks read the primary key and `chronon_run_root_job`.
#[doc(hidden)]
pub const PICK_FINISHED_RUNS_SQL: &str = "SELECT r.run_id FROM chronon_run r
         WHERE r.status IN ('success', 'failed', 'canceled', 'timeout')
           AND COALESCE(r.finished_at, r.scheduled_for) < ?
           AND NOT EXISTS (
             SELECT 1 FROM chronon_run root
             WHERE root.run_id = COALESCE(r.root_run_id, r.run_id)
               AND root.status NOT IN ('success', 'failed', 'canceled', 'timeout')
           )
           AND NOT EXISTS (
             SELECT 1 FROM chronon_run member
             WHERE member.root_run_id = COALESCE(r.root_run_id, r.run_id)
               AND member.status NOT IN ('success', 'failed', 'canceled', 'timeout')
           )
         LIMIT ?";

/// Ids per `IN (...)` list when deleting set rows: well under SQLite's and Postgres' bind limits.
const SET_DELETE_CHUNK: usize = 500;

/// Delete one batch of finished runs and the sets they parented, in one transaction.
macro_rules! delete_finished_runs_tx {
    ($pool:expr, $dialect:expr, $cutoff:expr, $limit:expr) => {{
        let mut tx = $pool.begin().await.map_err(map_err)?;
        let delete_runs = bind_sql(
            $dialect,
            &format!("DELETE FROM chronon_run WHERE run_id IN ({PICK_FINISHED_RUNS_SQL}) RETURNING run_id"),
        );
        let deleted: Vec<(String,)> = sqlx::query_as(&delete_runs)
            .bind($cutoff)
            .bind($limit)
            .fetch_all(&mut *tx)
            .await
            .map_err(map_err)?;
        for chunk in deleted.chunks(SET_DELETE_CHUNK) {
            let marks = vec!["?"; chunk.len()].join(", ");
            for table in ["chronon_child_set", "chronon_shard_set"] {
                let sql = bind_sql(
                    $dialect,
                    &format!("DELETE FROM {table} WHERE parent_run_id IN ({marks})"),
                );
                let mut q = sqlx::query(&sql);
                for (run_id,) in chunk {
                    q = q.bind(run_id);
                }
                q.execute(&mut *tx).await.map_err(map_err)?;
            }
        }
        tx.commit().await.map_err(map_err)?;
        deleted.len()
    }};
}

pub(crate) async fn delete_finished_runs_before(
    store: &SqlSchedulerStore,
    cutoff: DateTime<Utc>,
    limit: usize,
) -> Result<u64> {
    if limit == 0 {
        return Ok(0);
    }
    let limit = i64::try_from(limit).unwrap_or(i64::MAX);
    let deleted = match &store.pool {
        crate::SqlPool::Sqlite(pool) => {
            delete_finished_runs_tx!(pool, store.dialect, cutoff, limit)
        }
        crate::SqlPool::Postgres(pool) => {
            delete_finished_runs_tx!(pool, store.dialect, cutoff, limit)
        }
    };
    Ok(u64::try_from(deleted).unwrap_or(u64::MAX))
}
