//! Inclusive phase timings; nested phases must not be summed into open time.

/// Report the start, duration and outcome of one phase of an open.
///
/// # Errors
/// Returns the error of `action` unchanged.
pub fn measure<T, E>(phase: &'static str, action: impl FnOnce() -> Result<T, E>) -> Result<T, E> {
    let started = std::time::Instant::now();
    tracing::info!(target: "midge::recovery", phase, started = true, "recovery phase started");
    let result = action();
    tracing::info!(
        target: "midge::recovery",
        phase,
        completed = true,
        elapsed_ns = u64::try_from(started.elapsed().as_nanos()).unwrap_or(u64::MAX),
        failed = result.is_err(),
        "recovery phase completed"
    );
    result
}
