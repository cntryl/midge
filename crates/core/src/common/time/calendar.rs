//! UTC timestamps used in persisted records and provider request signatures.

use std::fmt::Write;
use time::format_description::well_known::Rfc3339;
use time::macros::format_description;
use time::{OffsetDateTime, UtcDateTime};

/// Normalize a stored UTC or offset timestamp, rejecting out-of-range instants.
#[must_use]
pub fn parse_rfc3339(value: &str) -> Option<UtcDateTime> {
    OffsetDateTime::parse(value, &Rfc3339)
        .ok()?
        .checked_to_utc()
}

/// Keep the existing UTC suffix and the shortest whole group of fractional digits.
#[must_use]
pub fn rfc3339(value: UtcDateTime) -> String {
    let mut text = format!(
        "{}T{:02}:{:02}:{:02}",
        value.date(),
        value.hour(),
        value.minute(),
        value.second()
    );
    let nanos = value.nanosecond();
    if nanos != 0 {
        let (fraction, width) = if nanos.is_multiple_of(1_000_000) {
            (nanos / 1_000_000, 3)
        } else if nanos.is_multiple_of(1_000) {
            (nanos / 1_000, 6)
        } else {
            (nanos, 9)
        };
        write!(text, ".{fraction:0width$}").expect("writing to a string cannot fail");
    }
    text.push_str("+00:00");
    text
}

/// HTTP date used by Azure and GCS signing.
#[must_use]
pub fn http_date(value: UtcDateTime) -> String {
    value
        .format(format_description!(
            "[weekday repr:short], [day] [month repr:short] [year] [hour]:[minute]:[second] GMT"
        ))
        .expect("UTC date has all HTTP date fields")
}

/// The signing scope date and request timestamp must come from one clock reading.
#[must_use]
pub fn aws_dates(value: UtcDateTime) -> (String, String) {
    let date = value
        .format(format_description!("[year][month][day]"))
        .expect("UTC date has all signing fields");
    let timestamp = format!(
        "{date}T{:02}{:02}{:02}Z",
        value.hour(),
        value.minute(),
        value.second()
    );
    (date, timestamp)
}

#[cfg(test)]
mod tests {
    use super::*;
    use time::macros::utc_datetime;

    #[test]
    fn should_keep_the_stored_utc_precision_for_lease_records() {
        // Arrange
        let cases = [
            (
                utc_datetime!(2026-01-02 03:04:05),
                "2026-01-02T03:04:05+00:00",
            ),
            (
                utc_datetime!(2026-01-02 03:04:05.100),
                "2026-01-02T03:04:05.100+00:00",
            ),
            (
                utc_datetime!(2026-01-02 03:04:05.000120),
                "2026-01-02T03:04:05.000120+00:00",
            ),
            (
                utc_datetime!(2026-01-02 03:04:05.000000001),
                "2026-01-02T03:04:05.000000001+00:00",
            ),
        ];

        // Act
        let written = cases.map(|(date, _)| rfc3339(date));

        // Assert
        assert_eq!(written, cases.map(|(_, text)| text));
    }

    #[test]
    fn should_preserve_signing_dates_at_the_utc_day_boundary() {
        // Arrange
        let instant = utc_datetime!(2026-01-02 00:00:01.987654321);

        // Act
        let (date, timestamp) = aws_dates(instant);
        let header = http_date(instant);

        // Assert
        assert_eq!(date, "20260102");
        assert_eq!(timestamp, "20260102T000001Z");
        assert_eq!(header, "Fri, 02 Jan 2026 00:00:01 GMT");
    }
}
