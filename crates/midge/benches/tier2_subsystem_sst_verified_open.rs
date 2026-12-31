//! Compare the first hit through a selected V12 table against opening the
//! same file directly.
#[path = "../../table/tests/fixtures/layout.rs"]
mod layout;

use cntryl_midge_core::common::resource_budget::ResourceBudget;
use cntryl_midge_core::io::FsPath;
use cntryl_midge_durability::selection::table::TableId;
use cntryl_midge_table::sst::v12;
use cntryl_stress::{
    black_box, stress, stress_main, ObservationDirection, ObservationUnit, StressContext,
};
use layout::{Fixture, TABLE, V12};

fn measure(ctx: &mut StressContext, page_bytes: usize) {
    let fixture = Fixture::new(page_bytes);
    let id = TableId {
        database: [11; 16],
        table: TABLE,
        family: 0,
    };
    let name = id.name();
    let directory = fixture.directory.path();
    std::fs::copy(directory.join(V12), directory.join(&name)).expect("stage selected V12 fixture");
    let path = FsPath::new(&name);
    let fs = fixture.fs.as_ref();
    let memory = || ResourceBudget::new(48 * 1024 * 1024);
    let selected = id.verify(fs, memory().into()).expect("verify V12 fixture");
    let direct = || {
        let file = fs.open_read(&path).expect("open V12 fixture");
        v12::Reader::open(file, id.table, id.family, memory().into())
            .expect("direct V12 open")
            .without_cache()
    };
    let verified = || {
        selected
            .open_local(fs, memory().into())
            .expect("selected V12 open")
            .without_cache()
    };
    let key = &fixture.probes[0];
    let raw = direct();
    let checked = verified();
    let expected = fixture.state(key, u64::MAX);
    assert_eq!(raw.get(key, u64::MAX, 0).unwrap(), expected);
    assert_eq!(checked.get(key, u64::MAX, 0).unwrap(), expected);
    assert_eq!(raw.read_counts(), checked.read_counts());
    assert_eq!(
        checked.get(&fixture.history, 1, 0).unwrap(),
        fixture.state(&fixture.history, 1)
    );
    assert_eq!(selected.length(), fixture.size());
    ctx.parameter("page_bytes", page_bytes);
    for (name, bytes) in [
        ("v12_file_bytes", selected.length()),
        ("v12_first_metadata_bytes", raw.read_counts().0),
        ("v12_first_decoded_bytes", raw.read_counts().2),
    ] {
        ctx.record_observation(
            name,
            f64::from(u32::try_from(bytes).expect("fixture size fits u32")),
            ObservationUnit::Bytes,
            ObservationDirection::Informational,
        );
    }
    drop((raw, checked));
    ctx.benchmark(format!("v12_direct_first_{page_bytes}"))
        .operations_per_sample(8)
        .measure_batch(1, || {
            black_box(direct().get(key, u64::MAX, 0).expect("direct V12 hit"));
        });
    ctx.benchmark(format!("v12_verified_first_{page_bytes}"))
        .operations_per_sample(8)
        .measure_batch(1, || {
            black_box(verified().get(key, u64::MAX, 0).expect("verified V12 hit"));
        });
}

#[stress(tier = 2, metadata(component = "sst_layout", scenario = "verified_8k"))]
fn verified_8k(ctx: &mut StressContext) {
    measure(ctx, 8 * 1024);
}

#[stress(
    tier = 2,
    metadata(component = "sst_layout", scenario = "verified_16k")
)]
fn verified_16k(ctx: &mut StressContext) {
    measure(ctx, 16 * 1024);
}

#[stress(
    tier = 2,
    metadata(component = "sst_layout", scenario = "verified_32k")
)]
fn verified_32k(ctx: &mut StressContext) {
    measure(ctx, 32 * 1024);
}

#[stress(
    tier = 2,
    metadata(component = "sst_layout", scenario = "verified_64k")
)]
fn verified_64k(ctx: &mut StressContext) {
    measure(ctx, 64 * 1024);
}

stress_main!();
