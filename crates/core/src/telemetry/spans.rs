//! Helpers shared by the `midge.*` spans.

use crate::common::MidgeError;

/// A size, count or id as a span or event field.
///
/// OpenTelemetry has no unsigned numbers, and `tracing-opentelemetry` exports
/// a `u64` field as a string, so numeric fields are recorded as `i64`. A value
/// that does not fit is recorded as `i64::MAX`.
#[must_use]
pub fn number(value: impl TryInto<i64>) -> i64 {
    value.try_into().unwrap_or(i64::MAX)
}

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

#[cfg(test)]
mod tests {
    use super::number;

    #[test]
    fn should_saturate_when_a_number_does_not_fit_the_exported_type() {
        // Arrange
        let largest = i64::MAX.unsigned_abs();

        // Act
        let numbers = [number(7_u32), number(largest), number(largest + 1)];

        // Assert
        assert_eq!(numbers, [7, i64::MAX, i64::MAX]);
        assert_eq!(number(u128::MAX), i64::MAX);
    }
}
