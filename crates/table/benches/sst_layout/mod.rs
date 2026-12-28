//! Layout observations for the shared correctness fixture.
#[path = "../../tests/fixtures/layout.rs"]
mod layout;
use cntryl_stress::{ObservationDirection, ObservationUnit, StressContext};
pub use layout::*;

impl Fixture {
    pub fn record_size(&self, ctx: &mut StressContext, partitioned: bool) {
        let size = self.size(partitioned);
        let reader = self.open(partitioned);
        observation(ctx, "sst_bytes", size, ObservationUnit::Bytes);
        observation(
            ctx,
            "metadata_on_open",
            reader.metadata_bytes(),
            ObservationUnit::Bytes,
        );
        reader.get(&self.probes[0], u64::MAX);
        if let Reader::Partitioned(reader) = &reader {
            observation(
                ctx,
                "v6_first_decoded_data_bytes",
                reader.read_counts().2,
                ObservationUnit::Bytes,
            );
        }
        observation(
            ctx,
            "metadata_after_first",
            reader.metadata_bytes(),
            ObservationUnit::Bytes,
        );
        for key in &self.probes[1..32] {
            reader.get(key, u64::MAX);
        }
        observation(
            ctx,
            "metadata_after_mixed",
            reader.metadata_bytes(),
            ObservationUnit::Bytes,
        );
        let (_, pages) = reader.get(&self.history, 1);
        observation(
            ctx,
            "oldest_snapshot_data_pages",
            pages,
            ObservationUnit::Count,
        );
    }
}

fn observation(ctx: &mut StressContext, name: &str, value: u64, unit: ObservationUnit) {
    ctx.record_observation(
        name,
        f64::from(u32::try_from(value).unwrap()),
        unit,
        ObservationDirection::Informational,
    );
}
