//! Compare the first hit through a selected V6 table against opening the
//! same file directly. Keep the V5 reader as a separate routing control.
#[path = "../../table/tests/fixtures/layout.rs"]
mod layout;

use cntryl_midge_core::common::resource_budget::ResourceBudget;
use cntryl_midge_core::io::FsPath;
use cntryl_midge_durability::selection::table::TableId;
use cntryl_midge_table::sst::{fs::SstFileIo, v6};
use cntryl_stress::{
    black_box, stress, stress_main, ObservationDirection, ObservationUnit, StressContext,
};
use layout::{Fixture, Reader, TABLE, V5, V6};

fn measure(ctx: &mut StressContext, page_bytes: usize) {
    let fixture = Fixture::new(page_bytes);
    let id = TableId {
        database: [11; 16],
        table: TABLE,
        family: 0,
    };
    let name = id.name();
    let directory = fixture.directory.path();
    std::fs::copy(directory.join(V6), directory.join(&name)).expect("stage selected V6 fixture");
    let path = FsPath::new(&name);
    let fs = fixture.fs.as_ref();
    let memory = || ResourceBudget::new(48 * 1024 * 1024);
    let selected = id.verify(fs, memory().into()).expect("verify V6 fixture");
    let direct = || {
        let file = fs.open_read(&path).expect("open V6 fixture");
        v6::Reader::open(file, id.table, id.family, memory().into())
            .expect("direct V6 open")
            .without_cache()
    };
    let verified = || {
        selected
            .open_local(fs, memory().into())
            .expect("selected V6 open")
            .without_cache()
    };
    let control = || {
        Reader::V5(
            SstFileIo::open_for_read(V5, fixture.fs.clone(), memory()).expect("open V5 control"),
        )
    };
    let key = &fixture.probes[0];
    let v5 = control();
    let raw = direct();
    let checked = verified();
    let expected = v5.get(key, u64::MAX).0;
    assert_eq!(raw.get(key, u64::MAX, 0).unwrap(), expected);
    assert_eq!(checked.get(key, u64::MAX, 0).unwrap(), expected);
    assert_eq!(raw.read_counts(), checked.read_counts());
    assert_eq!(
        checked.get(&fixture.history, 1, 0).unwrap(),
        v5.get(&fixture.history, 1).0
    );
    assert_eq!(selected.length(), fixture.size(true));
    ctx.parameter("page_bytes", page_bytes);
    for (name, bytes) in [
        ("v5_file_bytes", fixture.size(false)),
        ("v5_metadata_bytes", v5.metadata_bytes()),
        ("v6_file_bytes", selected.length()),
        ("v6_first_metadata_bytes", raw.read_counts().0),
        ("v6_first_decoded_bytes", raw.read_counts().2),
    ] {
        ctx.record_observation(
            name,
            f64::from(u32::try_from(bytes).expect("fixture size fits u32")),
            ObservationUnit::Bytes,
            ObservationDirection::Informational,
        );
    }
    drop((v5, raw, checked));
    ctx.benchmark(format!("v5_direct_first_{page_bytes}"))
        .operations_per_sample(8)
        .measure_batch(1, || {
            black_box(control().get(key, u64::MAX).0);
        });
    ctx.benchmark(format!("v6_direct_first_{page_bytes}"))
        .operations_per_sample(8)
        .measure_batch(1, || {
            black_box(direct().get(key, u64::MAX, 0).expect("direct V6 hit"));
        });
    ctx.benchmark(format!("v6_verified_first_{page_bytes}"))
        .operations_per_sample(8)
        .measure_batch(1, || {
            black_box(verified().get(key, u64::MAX, 0).expect("verified V6 hit"));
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
