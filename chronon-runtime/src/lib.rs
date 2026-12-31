//! Chronon runtime assembly and deployment loops.
//!
//! Wires store, scheduler, executor, and background loops via [`ChrononBuilder`]. Hosts select
//! a [`DeploymentShape`] (embedded, coordinator-only, worker, or remote client) at build time.
//!
//! Start with the public crate docs (`chronon`) for a guided topology walkthrough. This crate
//! holds the assembly APIs: [`ChrononBuilder`], [`Chronon::run`], [`CoordinatorService`], and
//! [`RemoteCoordinatorClient`].
//!
//! # Configuration
//!
//! [`ChrononBuilder::tick_interval_ms`] overrides `CHRONON_TICK_INTERVAL_MS`. Partition count
//! is read from `CHRONON_NUM_PARTITIONS` only (not configurable on the builder). See the
//! `chronon-scheduler` crate for the full environment variable reference.
//!
//! See also: [`builder`] (alias for [`ChrononBuilder::new`]).

mod builder;
mod children;
mod claim;
mod coordinator;
mod coordinator_service;
mod embedded;
mod env;
mod events;
mod lease_guard;
mod reclaim;
mod remote_client;
mod retention;
mod retry;
mod run_scope;
mod runtime;
mod sharding;
mod spawn;
mod worker;

pub use builder::{builder, ChrononBuilder, DeploymentShape};
pub use coordinator_service::CoordinatorService;
pub use remote_client::{resolve_remote_base_url, JobSummary, RemoteCoordinatorClient};
pub use retention::{DEFAULT_RUN_RETENTION_DAYS, RUN_RETENTION_DAYS_ENV};
pub use retry::finalize_failed_run;
pub use run_scope::{RunControlExt, RunScope, MAX_OUTPUT_BYTES, MAX_OUTPUT_KEYS};
pub use runtime::Chronon;
pub use sharding::ShardSetSummary;
pub use spawn::ChildSpawner;
