//! A physical partition can end between any two versions, including versions
//! of the same key. All partitions make up one frozen source and one cut.
use super::{
    frozen_points, frozen_ranges, invalid, point, Fingerprint, FrozenFlush, MidgeResult,
    RangeTombstone, ResourceBudget, Sha256, SkipListMemtable, Source, TableId, VerifiedTable,
};
use crate::selection::local::TableFactory;
use cntryl_midge_core::io::Fs;
use cntryl_midge_table::{
    memtable::{entry_type_of, size_bound},
    sst::traits::{DynSstWriter, SstFactory},
};
use sha2::Digest;
use std::{path::Path, sync::Arc};

pub(in crate::selection) struct PartitionedFlush<'a, 'f> {
    pub factory: &'a TableFactory<'f>,
    pub fs: &'a dyn Fs,
    pub budget: &'a ResourceBudget,
    pub through: u64,
    pub limit: usize,
}

struct Part {
    writer: Box<dyn DynSstWriter>,
    id: TableId,
    bound: usize,
    points: Sha256,
}

impl PartitionedFlush<'_, '_> {
    pub(in crate::selection) fn build(
        &self,
        source: Arc<SkipListMemtable>,
        mut reserved: impl FnMut(TableId) -> MidgeResult<()>,
        mut upload: impl FnMut(VerifiedTable) -> MidgeResult<VerifiedTable>,
    ) -> MidgeResult<FrozenFlush<'static>> {
        let expected = frozen_points(&source, self.budget)?;
        let (ranges, range_charge) = frozen_ranges(&source, self.budget)?;
        let mut writers = Builder {
            config: self,
            reserved: &mut reserved,
            upload: &mut upload,
            current: None,
            ranges: &[],
            outputs: Vec::new(),
        };
        let mut all_points = Sha256::new();
        source.visit_frozen_versions(self.budget, |key, value, seq, expiry, op| {
            writers.room_for(size_bound::point_bytes(
                key.len(),
                value.map_or(0, <[u8]>::len),
            ))?;
            let part = writers.current.as_mut().expect("partition writer");
            part.writer
                .add_sorted_with_meta(key, value, seq, entry_type_of(op), expiry)?;
            point(&mut part.points, key, seq, value, expiry);
            point(&mut all_points, key, seq, value, expiry);
            Ok(())
        })?;
        if expected != Fingerprint::from(all_points.finalize()) {
            return Err(invalid("frozen points changed during partitioning"));
        }
        writers.add_ranges(&ranges)?;
        writers.finish()?;
        let table = writers
            .outputs
            .pop()
            .ok_or_else(|| invalid("empty partitioned flush"))?;
        Ok(FrozenFlush {
            table,
            extra: writers.outputs,
            through: self.through,
            source: Source::Held(source),
            points: expected,
            budget: self.budget.clone(),
            ranges,
            range_charge,
        })
    }
}

struct Builder<'a, 'f, 'r, R, U> {
    config: &'a PartitionedFlush<'a, 'f>,
    reserved: &'a mut R,
    upload: &'a mut U,
    current: Option<Part>,
    ranges: &'r [RangeTombstone],
    outputs: Vec<VerifiedTable>,
}

impl<
        'r,
        R: FnMut(TableId) -> MidgeResult<()>,
        U: FnMut(VerifiedTable) -> MidgeResult<VerifiedTable>,
    > Builder<'_, '_, 'r, R, U>
{
    fn room_for(&mut self, bytes: usize) -> MidgeResult<()> {
        if self
            .current
            .as_ref()
            .is_some_and(|part| part.bound.saturating_add(bytes) > self.config.limit)
        {
            self.finish()?;
        }
        if self.current.is_none() {
            cntryl_midge_core::failpoints::fail_point!("midge::recovery::before_name_reservation");
            let writer = self
                .config
                .factory
                .create_for_compaction(self.config.budget.clone())?;
            let name = writer
                .output_name()
                .ok_or_else(|| invalid("missing V12 output ID"))?;
            let id = self.config.factory.identity(Path::new(&name))?;
            (self.reserved)(id)?;
            cntryl_midge_core::failpoints::fail_point!("midge::recovery::after_name_reservation");
            self.current = Some(Part {
                writer,
                id,
                bound: size_bound::FIXED_SST_BYTES,
                points: Sha256::new(),
            });
        }
        let part = self.current.as_mut().expect("partition writer");
        part.bound = part.bound.saturating_add(bytes);
        Ok(())
    }

    fn add_ranges(&mut self, ranges: &'r [RangeTombstone]) -> MidgeResult<()> {
        let mut start = 0;
        for (index, range) in ranges.iter().enumerate() {
            self.room_for(size_bound::range_bytes(range.start.len(), range.end.len()))?;
            if self.ranges.is_empty() {
                start = index;
            }
            self.current
                .as_mut()
                .expect("partition writer")
                .writer
                .add_range_tombstone(&range.start, &range.end, range.seq)?;
            self.ranges = &ranges[start..=index];
        }
        Ok(())
    }

    fn finish(&mut self) -> MidgeResult<()> {
        if let Some(Part {
            writer, id, points, ..
        }) = self.current.take()
        {
            writer.finish_to_path(Path::new(&id.name()))?;
            let table = id.verify_flush_rows(
                self.config.fs,
                self.config.through,
                points.finalize().into(),
                self.ranges,
                self.config.budget,
            )?;
            self.outputs.push((self.upload)(table)?);
            self.ranges = &[];
        }
        Ok(())
    }
}
