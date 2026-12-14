//! Chronon proc-macro crate.
//!
//! Provides the [`script`] attribute macro for auto-registering scheduled Rust functions.
//!
//! # Quick start
//!
//! 1. Annotate an async function with `#[chronon::script(name = "...")]`.
//! 2. First parameter must be `Box<dyn ScriptContext>`.
//! 3. Link the defining crate into your worker binary.
//! 4. Boot Chronon with `.auto_registry()` and a `ContextFactory` from `chronon-core`.
//!
//! # Identity
//!
//! Handlers receive `Box<dyn ScriptContext>`. At boot, install a factory on `ChrononBuilder`:
//!
//! - `JsonScriptContextFactory` for examples and actor-json-only handlers.
//! - A custom `ContextFactory` when handlers need application-specific session state rebuilt
//!   from `actor_json`.
//!
//! See `chronon-core` rustdoc for factory types. Runnable samples:
//! - `examples/script_macro.rs` — register script, `Job::new`, upsert, tick
//! - `examples/script_handle_job.rs` — typed `ScriptHandle` defaults

use proc_macro::TokenStream;

mod script;
mod script_attrs;
mod script_expand;
mod script_validate;

/// Marks an async function as a Chronon script, enabling automatic registration
/// and typed parameter handling.
///
/// # Requirements
///
/// - Function must be `async`
/// - First parameter must be `Box<dyn ScriptContext>`
/// - Return type must be `Result<()>` (for example `chronon_core::Result<()>`)
/// - `name` attribute is required and must be unique
/// - Parameters after `ScriptContext` must be simple identifiers
///
/// # Binding run values
///
/// `#[bind("name")]` on a parameter fills it from the run's values
/// (`chronon_core::ScriptContext::run`), decoded to the parameter's type, unless the job's
/// params have a key with the parameter's name, which wins. Names are listed in
/// `chronon_core::template::RUN_VALUE_NAMES`; a name the run has no value for fails the run with
/// `ChrononError::Template`. In the generated params struct a bound field is an `Option`, and
/// the script's signature metadata records it as `{"type": "u32", "bind": "run.attempt"}`.
///
/// ```ignore
/// #[chronon::script(name = "export_page")]
/// async fn export_page(
///     ctx: Box<dyn ScriptContext>,
///     #[bind("run.attempt")] attempt: u32,
///     page_size: u32,
/// ) -> chronon::Result<()> {
///     let _ = (ctx, attempt, page_size);
///     Ok(())
/// }
/// ```
///
/// Boot with `ChrononBuilder::auto_registry()` so inventory discovers the handler. In a
/// coordinator–worker split, link scripts into **worker** binaries. Prefer
/// `chronon_core::ScriptHandle` for typed job defaults; see the `chronon` crate getting-started
/// §4–5.
///
/// # Examples
///
/// ```ignore
/// use chronon::prelude::*;
///
/// #[chronon::script(name = "nightly_cleanup")]
/// async fn nightly_cleanup(
///     ctx: Box<dyn ScriptContext>,
///     retention_days: u32,
/// ) -> chronon::Result<()> {
///     let _ = (ctx.label(), retention_days);
///     Ok(())
/// }
/// ```
///
/// Runnable: `cargo run -p uf-chronon --example script_macro --features mem`
/// and `script_handle_job`.
#[proc_macro_attribute]
pub fn script(attr: TokenStream, item: TokenStream) -> TokenStream {
    script::script_impl(attr, item)
}
