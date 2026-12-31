//! Deadline adapters that preserve asynchronous buffer ownership.

use super::{
    cloud_to_storage_outcome, Arc, CloudCallback, CloudEvent, CloudOutcome, CloudReadOptions,
    CloudRequestOptions, CloudStorage, StorageCallback, StorageEvent, StorageObjectMetadata,
    StorageOutcome,
};
use crate::{RangeReadResult, StorageError, StoragePrecondition, StorageRequest};
use cntryl_midge_core::io::traits::{ChargedRead, ReadObserver};
use cntryl_midge_core::OperationDeadline;
use std::ops::Range;
use std::time::Instant;

fn exact_range_body(result: CloudOutcome<Vec<u8>>, len: u64) -> RangeReadResult {
    let bytes = result.map_err(super::storage_error_from_cloud)?;
    if u64::try_from(bytes.len()).ok() == Some(len) {
        Ok(bytes)
    } else {
        Err("remote SST range response length mismatch".into())
    }
}

fn range_within_object(read: &ChargedRead, size: u64) -> Option<Range<u64>> {
    let end = read.offset.checked_add(read.len)?;
    let charged = u64::try_from(read.reservation.bytes()).ok()?;
    (read.len > 0 && end <= size && read.len <= charged).then_some(read.offset..end)
}

fn pair_results(
    results: [Option<RangeReadResult>; 2],
    outstanding_error: &StorageError,
) -> [RangeReadResult; 2] {
    results.map(|result| result.unwrap_or_else(|| Err(outstanding_error.clone())))
}

struct PairObservations<'a> {
    observer: Option<&'a dyn ReadObserver>,
    started: [Option<Instant>; 2],
}

impl PairObservations<'_> {
    fn start(&mut self, slot: usize) {
        if let Some(observer) = self.observer {
            self.started[slot] = Some(Instant::now());
            observer.remote_range_started();
        }
    }

    fn finish(&mut self, slot: usize, bytes: Option<usize>) {
        if let Some((observer, started)) = self.observer.zip(self.started[slot].take()) {
            observer.remote_range_completed(
                u64::try_from(bytes.unwrap_or(0)).unwrap_or(u64::MAX),
                started.elapsed(),
                bytes.is_none(),
            );
        }
    }
}

impl Drop for PairObservations<'_> {
    fn drop(&mut self) {
        for slot in 0..self.started.len() {
            self.finish(slot, None);
        }
    }
}

impl CloudStorage {
    fn submit_admitted_range(
        &self,
        key: &str,
        range: Range<u64>,
        expected: StorageObjectMetadata,
        request: CloudRequestOptions,
        callback: CloudCallback,
    ) {
        self.reads.read(
            key,
            CloudReadOptions::default()
                .with_request_options(request)
                .with_range(range, expected),
            callback,
        );
    }

    pub(super) fn read_range_pair_admitted(
        &self,
        request: StorageRequest,
        reads: [ChargedRead; 2],
        observer: Option<&dyn ReadObserver>,
    ) -> Option<[RangeReadResult; 2]> {
        if !self.reads.supports_native_range_submission()
            || request.reservation.is_some()
            || Arc::ptr_eq(&reads[0].reservation, &reads[1].reservation)
        {
            return None;
        }
        let StoragePrecondition::IfMatch(expected) = request.precondition else {
            return None;
        };
        if !expected.same_version(&expected) {
            return None;
        }
        let [Some(first), Some(second)] = reads
            .each_ref()
            .map(|read| range_within_object(read, expected.size))
        else {
            return None;
        };
        if first.end > second.start && second.end > first.start {
            return None;
        }

        let deadline = request.deadline.earlier(OperationDeadline::from_budget(
            self.scoped_timeout(request.timeout),
        ));
        let deadline = self
            .startup_scope
            .as_ref()
            .map_or(deadline, |scope| deadline.earlier(scope.deadline()));
        let full_key = self.full_path(&request.key);
        let ranges = [first, second];
        let (sender, replies) = std::sync::mpsc::channel();
        let mut observations = PairObservations {
            observer,
            started: [None, None],
        };
        for (slot, (range, read)) in ranges.iter().zip(reads).enumerate() {
            if let Err(error) = self.check_startup_scope("cloud range GET submission") {
                return Some(pair_results([None, None], &error.into()));
            }
            if deadline.is_expired() {
                let error = crate::storage_timeout_error("cloud range GET submission timed out");
                return Some(pair_results([None, None], &error));
            }
            observations.start(slot);
            self.submit_admitted_range(
                &full_key,
                range.clone(),
                expected.clone(),
                CloudRequestOptions::default()
                    .with_range_pair_deadline(deadline)
                    .with_reservation(Some(read.reservation)),
                sender.clone(),
            );
        }
        drop(sender);
        Some(self.collect_range_pair(&full_key, &ranges, &replies, &deadline, &mut observations))
    }

    fn collect_range_pair(
        &self,
        key: &str,
        ranges: &[Range<u64>; 2],
        replies: &std::sync::mpsc::Receiver<CloudEvent>,
        deadline: &OperationDeadline,
        observations: &mut PairObservations<'_>,
    ) -> [RangeReadResult; 2] {
        let mut results = [None, None];
        let mut outstanding_error = StorageError::protocol("missing cloud range-pair response");
        for _ in ranges {
            let reply =
                match super::adapter::await_cloud_event(self, replies, deadline, "range GET") {
                    Ok(event) => event,
                    Err(error) => return pair_results(results, &error),
                };
            let CloudEvent::GetRange {
                key: returned,
                start,
                end,
                result,
            } = reply
            else {
                outstanding_error = StorageError::protocol("unexpected cloud range-pair response");
                continue;
            };
            let slot = ranges.iter().position(|range| {
                returned == key && start == range.start && end == Some(range.end)
            });
            let Some(slot) = slot else {
                outstanding_error =
                    StorageError::protocol("cloud range-pair response changed key or extent");
                continue;
            };
            if results[slot].is_some() {
                let error = StorageError::protocol("duplicate cloud range-pair response");
                return pair_results([None, None], &error);
            }
            let result = exact_range_body(result, ranges[slot].end - start);
            observations.finish(slot, result.as_ref().ok().map(Vec::len));
            results[slot] = Some(result);
        }
        pair_results(results, &outstanding_error)
    }

    pub(super) fn read_range_admitted(
        &self,
        key: &str,
        range: std::ops::Range<u64>,
        expected: StorageObjectMetadata,
        timeout: std::time::Duration,
        reservation: Option<Arc<cntryl_midge_core::common::resource_budget::ResourceReservation>>,
        callback: &crate::RangeReadCallback,
    ) {
        let timeout = self.scoped_timeout(timeout);
        let deadline = OperationDeadline::from_budget(timeout);
        let start = range.start;
        let end = range.end;
        if timeout.is_zero() {
            let _ = callback.send(Err(crate::storage_timeout_error(
                "conditional range request has no remaining budget",
            )));
            return;
        }
        if start >= end || end > expected.size || !expected.same_version(&expected) {
            let _ = callback.send(Err("invalid conditional range request".into()));
            return;
        }
        let full_key = self.full_path(key);
        let (tx, rx) = std::sync::mpsc::channel();
        self.submit_admitted_range(
            &full_key,
            start..end,
            expected,
            CloudRequestOptions::default()
                .with_deadline(deadline)
                .with_reservation(reservation),
            tx,
        );
        let result = match super::adapter::await_cloud_event(self, &rx, &deadline, "range GET") {
            Ok(CloudEvent::GetRange {
                key: returned,
                start: actual_start,
                end: actual_end,
                result,
            }) if returned == full_key && actual_start == start && actual_end == Some(end) => {
                exact_range_body(result, end - start)
            }
            Ok(event) => Err(crate::StorageError::protocol(format!(
                "unexpected conditional range response: {event:?}"
            ))),
            Err(error) => Err(error),
        };
        let _ = callback.send(result);
    }
    pub(super) fn write_admitted(
        &self,
        key: &str,
        data: Vec<u8>,
        headers: Vec<(String, String)>,
        timeout: std::time::Duration,
        reservation: Option<Arc<cntryl_midge_core::common::resource_budget::ResourceReservation>>,
        callback: &StorageCallback,
    ) {
        let timeout = self.scoped_timeout(timeout);
        let deadline = cntryl_midge_core::OperationDeadline::from_budget(timeout);
        if timeout.is_zero() {
            let _ = callback.send(StorageEvent::WriteComplete {
                key: key.to_string(),
                result: StorageOutcome::Err(crate::storage_timeout_error(
                    "cloud PUT refused because no callback budget remained",
                )),
            });
            return;
        }
        let (tx, rx) = std::sync::mpsc::channel();
        self.writes.write(
            &self.full_path(key),
            data,
            CloudRequestOptions::default()
                .with_deadline(deadline)
                .with_headers(headers)
                .with_reservation(reservation),
            tx,
        );
        let event = match super::adapter::await_cloud_event(self, &rx, &deadline, "PUT") {
            Ok(CloudEvent::Put { result, .. }) => StorageEvent::WriteComplete {
                key: key.to_string(),
                result: cloud_to_storage_outcome(result),
            },
            Ok(other) => StorageEvent::WriteComplete {
                key: key.to_string(),
                result: StorageOutcome::Err(
                    format!("unexpected cloud PUT response: {other:?}").into(),
                ),
            },
            Err(error) => StorageEvent::WriteComplete {
                key: key.to_string(),
                result: StorageOutcome::Err(error),
            },
        };
        let _ = callback.send(event);
    }
}
