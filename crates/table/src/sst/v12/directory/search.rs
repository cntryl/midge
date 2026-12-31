//! Optional decoded routing for small point directories with short fences.
use super::super::ResourceReservation;
use super::{compare_point, Child, Directory, PointProbe, PointRecord, ReadMemory};
use crate::sst::bloom::reader::BloomProbeMemo;
use cntryl_midge_core::common::MidgeResult;
use std::ops::Range;

const MAX_FENCE_BYTES: usize = 32;
const MAX_POINTS: usize = 256;

pub(super) struct PointSearch {
    points: Box<[IndexedPoint]>,
    charge: ResourceReservation,
}

struct IndexedPoint {
    upper: [u8; MAX_FENCE_BYTES],
    upper_len: usize,
    sequence: u64,
    child: Child,
    filter: Range<usize>,
    bloom: BloomProbeMemo,
    continues: bool,
}

impl IndexedPoint {
    fn upper(&self) -> &[u8] {
        &self.upper[..self.upper_len]
    }
}

impl PointSearch {
    pub fn build(dir: &Directory, memory: &ReadMemory, allowance: usize) -> Option<Self> {
        if dir.count > MAX_POINTS {
            return None;
        }
        let bytes = size_of::<Self>() + dir.count * size_of::<IndexedPoint>();
        if bytes > allowance {
            return None;
        }
        let charge = memory
            .reserve_spare(bytes, "V12 decoded point fences")
            .ok()?;
        let mut points: Vec<IndexedPoint> = Vec::with_capacity(dir.count);
        let mut upper = [0; MAX_FENCE_BYTES];
        let mut upper_len = 0;
        for index in 0..dir.count {
            let (shared, suffix, fields) = dir.point_fence(index).ok()?;
            if shared > upper_len {
                return None;
            }
            upper_len = shared.checked_add(suffix.len())?;
            upper.get_mut(shared..upper_len)?.copy_from_slice(suffix);
            let (record, filter_offset) = dir.point_record_and_filter_offset(fields).ok()?;
            if points.last().is_some_and(|previous| {
                compare_point(
                    previous.upper(),
                    previous.sequence,
                    &upper[..upper_len],
                    record.sequence,
                )
                .is_gt()
            }) {
                return None;
            }
            points.push(IndexedPoint {
                upper,
                upper_len,
                sequence: record.sequence,
                child: record.child,
                filter: filter_offset..filter_offset + record.bloom.len(),
                bloom: BloomProbeMemo::default(),
                continues: record.continues,
            });
        }
        Some(Self {
            points: points.into_boxed_slice(),
            charge,
        })
    }

    pub fn bytes(&self) -> usize {
        self.charge.bytes()
    }

    pub fn seek<'a>(
        &'a self,
        filters: &'a [u8],
        key: &[u8],
        snapshot: u64,
    ) -> Option<PointProbe<'a>> {
        let index = self.points.partition_point(|point| {
            compare_point(point.upper(), point.sequence, key, snapshot).is_lt()
        });
        (index < self.points.len()).then(|| self.probe(filters, index))
    }

    pub fn probe<'a>(&'a self, filters: &'a [u8], index: usize) -> PointProbe<'a> {
        let point = &self.points[index];
        PointProbe {
            index,
            upper: point.upper(),
            record: PointRecord {
                sequence: point.sequence,
                child: point.child,
                bloom: &filters[point.filter.clone()],
                continues: point.continues,
            },
        }
    }

    pub fn probe_leaf(
        &self,
        filters: &[u8],
        index: usize,
        key: &[u8],
    ) -> MidgeResult<(Child, Option<bool>)> {
        let point = &self.points[index];
        let filter = &filters[point.filter.clone()];
        let reject = if filter.is_empty() {
            None
        } else {
            Some(
                point
                    .bloom
                    .view(filter)?
                    .contains(key)
                    .definitely_not_present(),
            )
        };
        Ok((point.child, reject))
    }
}
