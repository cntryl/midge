//! Experimental pre-reader routing for one immutable SST catalog.

use super::{Arc, FileMeta, SstReadView};
use crate::runtime::read_resources::ReadResources;
use cntryl_midge_core::common::resource_budget::ResourceReservation;
use cntryl_midge_core::common::{MidgeError, MidgeResult};
use cntryl_midge_table::sst::erf::{BeamSignature, Erf, GlobalOpticalField, Probe};
use cntryl_midge_table::sst::SstStateReader;

pub(in crate::runtime) enum Route<'a> {
    Absent,
    Candidate(&'a FileMeta),
    Fallback,
}

pub(super) struct OpticalRouter {
    field: GlobalOpticalField,
    filter: Erf,
    files: Vec<Arc<FileMeta>>,
    has_ranges: bool,
    _reservation: ResourceReservation,
}

impl std::fmt::Debug for OpticalRouter {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("OpticalRouter")
            .field("files", &self.files.len())
            .field("has_ranges", &self.has_ranges)
            .finish_non_exhaustive()
    }
}

impl SstReadView {
    pub(crate) fn prepare_optical_field(
        &self,
        resources: &ReadResources,
        buckets: usize,
    ) -> MidgeResult<()> {
        if self.optical.get().is_some() {
            return Ok(());
        }
        let bytes = buckets
            .checked_mul(Erf::BUCKET_BYTES)
            .and_then(|bytes| {
                bytes.checked_add(self.file_count().saturating_mul(size_of::<Arc<FileMeta>>()))
            })
            .and_then(|bytes| bytes.checked_add(size_of::<OpticalRouter>()))
            .ok_or_else(|| MidgeError::ResourceLimit("optical field size overflow".into()))?;
        let reservation = resources
            .metadata_budget()
            .reserve_spare(bytes, "optical field")?;
        let mut router = OpticalRouter {
            field: GlobalOpticalField::default(),
            filter: Erf::new(buckets)?,
            files: Vec::with_capacity(self.file_count()),
            has_ranges: false,
            _reservation: reservation,
        };
        for file in self.shared_files() {
            router.add_file(resources, file)?;
        }
        // Competing builders see the same pinned files. Only a complete
        // field becomes visible, and the unsuccessful builder drops its charge.
        let _ = self.optical.set(Box::new(router));
        Ok(())
    }

    pub(in crate::runtime) fn optical_route(&self, key: &[u8]) -> Route<'_> {
        let Some(router) = self.optical.get() else {
            return Route::Fallback;
        };
        // A range delete can affect a key with no point entry in its file.
        if router.has_ranges {
            return Route::Fallback;
        }
        match router.filter.probe(key) {
            Probe::Absent => Route::Absent,
            Probe::Candidate(id) => router
                .files
                .get(usize::from(id))
                .map_or(Route::Fallback, |file| Route::Candidate(file)),
            Probe::Ambiguous if !router.field.may_contain(key) => Route::Absent,
            Probe::Ambiguous => Route::Fallback,
        }
    }
}

impl OpticalRouter {
    fn add_file(&mut self, resources: &ReadResources, file: &Arc<FileMeta>) -> MidgeResult<()> {
        let id = u16::try_from(self.files.len())
            .map_err(|_| MidgeError::ResourceLimit("too many files for optical routing".into()))?;
        let reader = resources.open_for_optical_field(file)?;
        self.has_ranges |= !reader.range_tombstones_ref().is_empty();
        let versions = Box::new(reader).raw_version_cursor_with_budget(
            None,
            None,
            Some(resources.data_budget().share().clone()),
        )?;
        let mut beam = BeamSignature::default();
        let mut previous = None;
        for version in versions {
            let key = version?.key;
            // The cursor delivers contiguous versions, including point deletes
            // and expired values. Each distinct key contributes once per file.
            if previous.as_ref() != Some(&key) {
                self.filter.insert(&key, id)?;
                beam.insert(&key)?;
                previous = Some(key);
            }
        }
        self.field.add(&beam)?;
        self.files.push(Arc::clone(file));
        Ok(())
    }
}
