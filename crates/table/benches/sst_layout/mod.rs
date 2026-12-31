//! Layout observations for the shared correctness fixture.
#[path = "../../tests/fixtures/layout.rs"]
mod layout;
use cntryl_stress::{ObservationDirection, ObservationUnit, StressContext};
pub use layout::*;

impl Fixture {
    pub fn record_size(&self, ctx: &mut StressContext) {
        let size = self.size();
        let reader = self.open();
        observation(ctx, "sst_bytes", size, ObservationUnit::Bytes);
        observation(
            ctx,
            "metadata_on_open",
            reader.read_counts().0,
            ObservationUnit::Bytes,
        );
        point(&reader, &self.probes[0], u64::MAX);
        observation(
            ctx,
            "v12_first_decoded_data_bytes",
            reader.read_counts().2,
            ObservationUnit::Bytes,
        );
        observation(
            ctx,
            "metadata_after_first",
            reader.read_counts().0,
            ObservationUnit::Bytes,
        );
        for key in &self.probes[1..32] {
            point(&reader, key, u64::MAX);
        }
        observation(
            ctx,
            "metadata_after_mixed",
            reader.read_counts().0,
            ObservationUnit::Bytes,
        );
        let (_, pages) = point(&reader, &self.history, 1);
        observation(
            ctx,
            "oldest_snapshot_data_pages",
            pages,
            ObservationUnit::Count,
        );
    }
}

pub fn observation(ctx: &mut StressContext, name: &str, value: u64, unit: ObservationUnit) {
    ctx.record_observation(
        name,
        f64::from(u32::try_from(value).unwrap()),
        unit,
        ObservationDirection::Informational,
    );
}
