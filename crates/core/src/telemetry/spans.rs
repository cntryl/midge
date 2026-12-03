//! Helpers shared by the `midge.*` spans.

use crate::common::MidgeError;

/// Mark `span` failed: status Error plus the low-cardinality `error.type`.
///
/// The span must declare both fields as `tracing::field::Empty` when it is
/// created. The error message is never recorded, because messages can name
/// keys, paths or provider details.
pub fn record_failure(span: &tracing::Span, error: &MidgeError) {
    span.record("otel.status_code", "ERROR");
    span.record("error.type", error.error_type());
}

/// Run one manifest checkpoint inside a `midge.checkpoint` span.
///
/// # Errors
///
/// Returns whatever `checkpoint` returns; a failure also marks the span.
pub fn checkpoint<T>(checkpoint: impl FnOnce() -> Result<T, MidgeError>) -> Result<T, MidgeError> {
    let span = tracing::info_span!(
        "midge.checkpoint",
        error.type = tracing::field::Empty,
        otel.status_code = tracing::field::Empty,
    );
    let result = span.in_scope(checkpoint);
    record_result(&span, &result);
    result
}

/// Mark `span` failed when `result` is an error.
pub fn record_result<T>(span: &tracing::Span, result: &Result<T, MidgeError>) {
    if let Err(error) = result {
        record_failure(span, error);
    }
}
